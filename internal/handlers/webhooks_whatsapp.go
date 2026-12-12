// WhatsApp webhook verification and durable message intake.
package handlers

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/novoapex/novoapex-backend-api/internal/auth"
	"github.com/novoapex/novoapex-backend-api/internal/events"
	"github.com/novoapex/novoapex-backend-api/internal/httpx"
	"github.com/novoapex/novoapex-backend-api/internal/queue"
)

// WebhookDeps carries the public-ingest collaborators.
type WebhookDeps struct {
	Pool        *pgxpool.Pool
	Publisher   queue.Publisher
	AppSecret   string // WHATSAPP_APP_SECRET; "" => warn-and-skip signature verification
	VerifyToken string // WHATSAPP_VERIFY_TOKEN for the GET hub handshake

	PaystackSecret string // PAYSTACK_SECRET_KEY for the payments provider registry
}

// MountWebhooks registers the public webhook surface on r:
//
//	GET+POST /webhooks/whatsapp
//	POST     /webhooks/payments/{provider}   (delegates to MountPaymentsIngest)
func MountWebhooks(r chi.Router, d WebhookDeps) {
	MountWhatsAppIngest(r, d)
	MountPaymentsIngest(r, PaymentsIngestDeps{Pool: d.Pool, Publisher: d.Publisher, PaystackSecret: d.PaystackSecret})
}

// MountWhatsAppIngest registers GET+POST /webhooks/whatsapp.
func MountWhatsAppIngest(r chi.Router, d WebhookDeps) {
	r.Get("/webhooks/whatsapp", ww_verify(d.VerifyToken))
	r.Post("/webhooks/whatsapp", ww_handle(d))
}

// ww_verify ports verifyWebhook (whatsapp.controller.ts:37-54). The challenge
// is echoed as a RAW string — Nest serialises returned strings via
// res.send(text/html), NOT JSON — so no envelope, no quotes, no newline.
func ww_verify(verifyToken string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		mode := q.Get("hub.mode")
		token := q.Get("hub.verify_token")
		challenge := q.Get("hub.challenge")

		if verifyToken != "" && mode == "subscribe" && token == verifyToken {
			slog.Info("Webhook verified successfully")
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, challenge)
			return
		}

		slog.Warn("Webhook verification failed")
		httpx.WriteError(w, r, httpx.NewHTTPException(http.StatusForbidden, "Verification failed"))
	}
}

// ww_metaEnvelope mirrors the Meta Cloud API webhook body shape we actually
// walk: {object, entry:[{id, changes:[{value:{messages[], metadata{}}}]}]}.
type ww_metaEnvelope struct {
	Object string     `json:"object"`
	Entry  []ww_entry `json:"entry"`
}

type ww_entry struct {
	ID      string      `json:"id"` // WABA id
	Changes []ww_change `json:"changes"`
}

type ww_change struct {
	Value ww_value `json:"value"`
}

type ww_statusError struct {
	Code    int    `json:"code"`
	Title   string `json:"title"`
	Message string `json:"message"`
}

type ww_status struct {
	ID          string           `json:"id"`
	Status      string           `json:"status"`
	RecipientID string           `json:"recipient_id"`
	Errors      []ww_statusError `json:"errors"`
}

type ww_value struct {
	Messages []json.RawMessage `json:"messages"`
	Statuses []ww_status       `json:"statuses"`
	Metadata struct {
		PhoneNumberID string `json:"phone_number_id"`
	} `json:"metadata"`
}

// ww_jobData mirrors WebhookProcessingJobData
// (libs/queue/src/schemas/webhook-processing.schema.ts):
// {idempotencyKey, payload:<enriched message>, receivedAt}.
type ww_jobData struct {
	IdempotencyKey string          `json:"idempotencyKey"`
	Payload        json.RawMessage `json:"payload"`
	ReceivedAt     string          `json:"receivedAt"`
}

// ww_handle ports handleWebhook (whatsapp.controller.ts:78-164).
func ww_handle(d WebhookDeps) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()

		// T5.2: read the raw body FULLY before any decoding — the HMAC is
		// computed over the exact bytes Meta signed; re-encoded JSON would
		// drift and fail verification.
		rawBody, err := io.ReadAll(r.Body)
		if err != nil {
			httpx.WriteError(w, r, fmt.Errorf("read webhook body: %w", err))
			return
		}

		if d.AppSecret == "" {
			httpx.WriteError(w, r, httpx.NewHTTPException(http.StatusServiceUnavailable, "Webhook signature secret is not configured"))
			return
		}
		if !ww_verifySignature(rawBody, r.Header.Get("X-Hub-Signature-256"), d.AppSecret) {
			httpx.WriteError(w, r, httpx.NewHTTPException(http.StatusForbidden, "Invalid signature"))
			return
		}

		var body ww_metaEnvelope
		if err := json.Unmarshal(rawBody, &body); err != nil {
			// Unparseable payloads cannot be walked; the controller contract
			// is ALWAYS {status:'ok'} — answering non-2xx would make Meta
			// redeliver a permanently malformed event forever.
			slog.Warn(fmt.Sprintf("Dropping unparseable WhatsApp webhook body (%d bytes): %v", len(rawBody), err))
			_ = httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
			return
		}

		// Early return (whatsapp.controller.ts:104-106).
		if body.Object != "whatsapp_business_account" {
			_ = httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
			return
		}

		for _, entry := range body.Entry {
			wabaID := entry.ID // entry.id ?? ''
			for _, change := range entry.Changes {
				value := change.Value
				recipientPhone := value.Metadata.PhoneNumberID

				for _, st := range value.Statuses {
					if st.Status == "failed" {
						errCode := 0
						errTitle := ""
						if len(st.Errors) > 0 {
							errCode = st.Errors[0].Code
							errTitle = st.Errors[0].Title
						}
						slog.WarnContext(ctx, "WhatsApp message delivery failed",
							"event", "whatsapp_delivery_failed",
							"messageId", st.ID,
							"recipient", auth.MaskPhone(st.RecipientID),
							"phoneNumberId", recipientPhone,
							"errorCode", errCode,
							"errorTitle", errTitle)
					}
				}

				for _, rawMsg := range value.Messages {
					var message map[string]any
					if err := json.Unmarshal(rawMsg, &message); err != nil {
						continue
					}
					messageID := ww_string(message, "id")
					senderPhone := ww_string(message, "from")

					// Composite idempotency key:
					// {wabaId}:{phoneNumber}:{messageId}
					idempotencyKey := wabaID + ":" + senderPhone + ":" + messageID

					// Referral capture logging (click-to-WhatsApp ads / QR);
					// keys mirror the processor's referral_captured context.
					if referral, ok := message["referral"].(map[string]any); ok {
						slog.Info("WhatsApp referral data detected",
							"event", "referral_captured",
							"senderPhone", senderPhone,
							"sourceType", referral["source_type"],
							"sourceId", referral["source_id"],
							"sourceUrl", referral["source_url"],
							"headline", referral["headline"])
					}

					// Attach extracted metadata for the processor.
					message["recipientPhone"] = recipientPhone
					enriched, err := json.Marshal(message)
					if err != nil {
						continue
					}

					job := ww_jobData{
						IdempotencyKey: idempotencyKey,
						Payload:        enriched,
						ReceivedAt:     time.Now().UTC().Format("2006-01-02T15:04:05.000Z07:00"),
					}

					if err := ww_ingestMessage(ctx, d, senderPhone, idempotencyKey, job); err != nil {
						httpx.WriteError(w, r, httpx.NewHTTPException(http.StatusServiceUnavailable, "Webhook persistence unavailable"))
						return
					}
				}
			}
		}

		// Always return 200 immediately after enqueuing.
		_ = httpx.WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}
}

func ww_ingestMessage(ctx context.Context, d WebhookDeps, senderPhone, idempotencyKey string, job ww_jobData) error {
	return persistWebhookJob(ctx, d.Pool, d.Publisher, events.TypeWhatsAppWebhookReceived, idempotencyKey, job)
}

// ww_verifySignature ports verifySignature (whatsapp.controller.ts:60-76):
// sha256=<hex hmac> over the raw body, constant-time compare after a length
// pre-check. Missing body or header fails.
func ww_verifySignature(rawBody []byte, signatureHeader, appSecret string) bool {
	if len(rawBody) == 0 || signatureHeader == "" {
		return false
	}
	mac := hmac.New(sha256.New, []byte(appSecret))
	mac.Write(rawBody)
	expected := "sha256=" + hex.EncodeToString(mac.Sum(nil))

	a := []byte(expected)
	b := []byte(signatureHeader)
	if len(a) != len(b) {
		return false
	}
	return hmac.Equal(a, b)
}

// ww_string reads a string field off a decoded message object; absent or
// non-string values yield "" (`x ?? ”` semantics).
func ww_string(m map[string]any, key string) string {
	s, _ := m[key].(string)
	return s
}
