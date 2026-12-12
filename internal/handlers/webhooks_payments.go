// Signed payment webhooks are persisted before acknowledgment.
package handlers

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/novoapex/novoapex-backend-api/internal/events"

	"github.com/novoapex/novoapex-backend-api/internal/httpx"
	"github.com/novoapex/novoapex-backend-api/internal/integrations/paystack"
	"github.com/novoapex/novoapex-backend-api/internal/queue"
)

// PaymentsIngestDeps carries the payments-ingest collaborators.
type PaymentsIngestDeps struct {
	Pool           *pgxpool.Pool
	Publisher      queue.Publisher
	PaystackSecret string // PAYSTACK_SECRET_KEY
}

// MountPaymentsIngest registers POST /webhooks/payments/{provider} on r.
func MountPaymentsIngest(r chi.Router, d PaymentsIngestDeps) {
	factory := wp_newProviderFactory(d.PaystackSecret)
	r.Post("/webhooks/payments/{provider}", wp_handle(factory, d.Publisher, d.Pool))
}

// PaymentProvider ports PaymentProvider
// (libs/common/src/payments/payment-provider.interface.ts) narrowed to what
// ingest needs: identity + signature verification.
type PaymentProvider interface {
	ProviderName() string
	VerifyWebhookSignature(body []byte, signature string) bool
}

// wp_paystackProvider adapts the paystack package onto PaymentProvider.
type wp_paystackProvider struct {
	secret string
}

func (p *wp_paystackProvider) ProviderName() string { return "paystack" }

func (p *wp_paystackProvider) VerifyWebhookSignature(body []byte, signature string) bool {
	if p.secret == "" {
		slog.Error("PAYSTACK_SECRET_KEY is not configured — cannot verify webhook")
		return false
	}
	return paystack.VerifyWebhookSignature(p.secret, body, signature)
}

// wp_providerFactory ports PaymentProviderFactory
// (payment-provider.factory.ts): getProvider/getDefaultProvider/
// getAvailableProviders over a registered map. Adding hubtel = one adapter +
// one registration.
type wp_providerFactory struct {
	providers map[string]PaymentProvider
}

func wp_newProviderFactory(paystackSecret string) *wp_providerFactory {
	ps := &wp_paystackProvider{secret: paystackSecret}
	return &wp_providerFactory{
		providers: map[string]PaymentProvider{
			ps.ProviderName(): ps,
			// "hubtel": register here when the provider exists
		},
	}
}

// GetProvider throws like the factory; callers translate the miss into the
// controller's 400 {"error":"Unknown provider"} branch.
func (f *wp_providerFactory) GetProvider(name string) (PaymentProvider, error) {
	if p, ok := f.providers[name]; ok {
		return p, nil
	}
	return nil, fmt.Errorf("Unknown payment provider: %q. Available providers: %s", //nolint:staticcheck // verbatim payment-provider.factory.ts message
		name, fmt.Sprint(f.GetAvailableProviders()))
}

// PaymentProviderNames lists the payment providers accepted at
// /webhooks/payments/{provider} (PaymentProviderFactory.getAvailableProviders),
// e.g. for API documentation.
func PaymentProviderNames() []string {
	return wp_newProviderFactory("").GetAvailableProviders()
}

func (f *wp_providerFactory) GetAvailableProviders() []string {
	names := make([]string, 0, len(f.providers))
	for n := range f.providers {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

// wp_paymentEventJob mirrors PaymentEventJobData
// (schemas/payment-event.schema.ts == workers.PaymentEventJob): exactly what
// both the BullMQ consumer and the asynq worker decode.
type wp_paymentEventJob struct {
	ProviderName string          `json:"providerName"`
	RawPayload   json.RawMessage `json:"rawPayload"`
	ReceivedAt   string          `json:"receivedAt"`
}

// wp_handle implements handleWebhook; every rejection path answers with the
// source's exact status + PLAIN body (never the Nest error envelope).
func wp_handle(factory *wp_providerFactory, publisher queue.Publisher, pool *pgxpool.Pool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		providerName := chi.URLParam(r, "provider")

		// 1. Resolve the provider.
		provider, err := factory.GetProvider(providerName)
		if err != nil {
			slog.Warn("Unknown payment provider in webhook URL",
				"event", "payment_webhook_unknown_provider",
				"providerName", providerName,
				"availableProviders", factory.GetAvailableProviders(),
				"error", err.Error())
			wp_plainJSON(w, http.StatusBadRequest, map[string]string{"error": "Unknown provider"})
			return
		}

		// 2. Raw body for signature verification (T5.2 raw-body capture).
		rawBody, err := io.ReadAll(r.Body)
		if err != nil || len(rawBody) == 0 {
			slog.Error("Raw body not available for signature verification",
				"event", "payment_webhook_no_raw_body",
				"providerName", providerName)
			wp_plainJSON(w, http.StatusInternalServerError, map[string]string{"error": "Server configuration error"})
			return
		}

		// 3. Verify webhook signature (header fallback chain preserved).
		signature := r.Header.Get("X-Paystack-Signature")
		if signature == "" {
			signature = r.Header.Get("X-Hubtel-Signature")
		}
		if !provider.VerifyWebhookSignature(rawBody, signature) {
			slog.Warn("Invalid webhook signature",
				"event", "payment_webhook_invalid_signature",
				"providerName", providerName)
			wp_plainJSON(w, http.StatusBadRequest, map[string]string{"error": "Invalid signature"})
			return
		}

		// 4. Parse body and enqueue for async processing.
		var parsed struct {
			Data struct {
				Reference string `json:"reference"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rawBody, &parsed); err != nil {
			// JSON.parse(rawBody.toString()) throws here on Node -> 500 via
			// the exceptions filter; mirror that envelope.
			httpx.WriteError(w, r, fmt.Errorf("parse webhook body: %w", err))
			return
		}

		key := fmt.Sprintf("payment:%s:%x", providerName, sha256.Sum256(rawBody))
		err = persistWebhookJob(ctx, pool, publisher, events.TypePaymentWebhookReceived, key, wp_paymentEventJob{
			ProviderName: providerName, RawPayload: json.RawMessage(rawBody),
			ReceivedAt: time.Now().UTC().Format(time.RFC3339Nano),
		})
		if err != nil {
			slog.Error("Failed to persist payment webhook", "error", err)
			wp_plainJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "Webhook persistence unavailable"})
			return
		}

		// Acknowledge durable receipt; Redis delivery may still be pending.
		wp_plainJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}
}

// wp_plainJSON writes Express res.json(...)-style bodies for this controller
// (plain objects without the Nest exceptions wrapper).
func wp_plainJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}
