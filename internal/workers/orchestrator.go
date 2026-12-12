// Package workers Phase order (handleConversation, conversation-orchestrator.service.ts:293-324):
//  1. resolveConversationContext (:326-384) — business lookup, customer
//     upsert w/ nested profile create, conversation upsert, inbound backfill
//  2. latest-message fetch (:301-304)
//  3. processMediaPayload (:386-444) — audio/image handling; media
//     collaborators are injectable (T8.15/T8.16 own the real services)
//  4. enforceSafetyGuardrails (:446-475) — already-escalated pause +
//     keyword fast-path (BEFORE history/LLM)
//  5. fetchConversationHistory (:477-509) — last 10+10 merged/sorted/
//     sliced/filtered
//  6. catalog context + already-shown products + LLM call (:511-537)
//  7. response handling (:539-644): low-confidence flag-only escalation →
//     image gating → image sends → text reply → intent/state transitions →
//     CRM signal emission
//
// Delta vs brief: no WA sender / MediaURLResolver dep exists here because the
// source never touches WhatsApp directly — enqueueOutboundMessage only writes
// an outbound_messages row and hands {outboundMessageId} to the outbound
// queue (:59-81); delivery belongs to Stage 8c's outbound worker.
package workers

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"github.com/novoapex/novoapex-backend-api/internal/db/gen"
	"github.com/novoapex/novoapex-backend-api/internal/domain"
	"github.com/novoapex/novoapex-backend-api/internal/events"
	"github.com/novoapex/novoapex-backend-api/internal/orchestrator"
	"github.com/novoapex/novoapex-backend-api/internal/queue"
)

const (
	// OrchestratorDebounceDelay mirrors `delay: 3000`
	// (webhook.processor.ts:158, orchestrator.processor.ts:85).
	OrchestratorDebounceDelay = 3 * time.Second

	orch24hWindow            = 24 * time.Hour
	orchSessionInactivityGap = 2 * time.Hour
	orchConfidenceFloor      = 0.7 // :539
	orchHistoryPerSide       = 10  // :481/:487

	orchKeywordReason   = "KEYWORD_MATCH"           // :461
	orchLowConfReason   = "LOW_CONFIDENCE"          // :543
	orchAudioLongReason = "AUDIO_TOO_LONG"          // :412
	orchMediaFailReason = "MEDIA_PROCESSING_FAILED" // :431

	orchConnectingMsg = "You are being connected to a human agent. Please wait."           // :468/:549
	orchAudioLongMsg  = "Voice note too long, escalating..."                               // :418
	orchMediaFailMsg  = "I had trouble processing your media. Let me get a human to help." // :437
)

// orchValidShortID mirrors VALID_SHORT_ID (:250) — LLM output is untrusted.
var orchValidShortID = regexp.MustCompile(`^[0-9a-f]{8}$`)

// ---------------------------------------------------------------------------
// deps + job shapes
// ---------------------------------------------------------------------------

// CatalogFunc mirrors CatalogRetrieverService.getContextForBusiness
// (catalog-retriever.service.ts:46). The inbound image, when present,
// travels as a data URL so sibling retrieval code can embed it without
// importing bytes-level media concerns.
type CatalogFunc func(ctx context.Context, businessID, userMessage, currency, latestImageDataURL string) (string, error)

// MediaProcessor bundles the two capabilities processMediaPayload needs
// (T8.15 WhatsAppMediaService.downloadMedia, T8.16 AudioTranscriptionService).
// Optional: nil Media escalates any media turn exactly like the source's
// catch-branch (:427-440).
type MediaProcessor interface {
	Download(ctx context.Context, mediaID string) ([]byte, error)
	Transcribe(ctx context.Context, media []byte) (string, error)
}

// OrchestratorDeps carries everything one debounced turn touches.
type OrchestratorDeps struct {
	db gen.DBTX

	Pool      *pgxpool.Pool
	Publisher queue.Publisher
	LLM       orchestrator.LLMClient
	Catalog   CatalogFunc // nil ⇒ empty catalog context (retrieval-failure path)
	Media     MediaProcessor
}

func (d OrchestratorDeps) database() gen.DBTX {
	if d.db != nil {
		return d.db
	}
	return d.Pool
}

// OrchestratorJob mirrors OrchestratorJobData (orchestrator.processor.ts:10-13);
// businessId/messageId are optional trace fields for producers.
type OrchestratorJob struct {
	BusinessID     string `json:"businessId,omitempty"`
	RecipientPhone string `json:"recipientPhone"`
	SenderPhone    string `json:"senderPhone"`
	MessageID      string `json:"messageId,omitempty"`
}

// OrchestratorDebounceTaskID is the fixed BullMQ jobId debounce key
// (webhook.processor.ts:151). See ORCHESTRATOR_DEBOUNCE.md for the design.
func OrchestratorDebounceTaskID(recipientPhone, senderPhone string) string {
	return "orchestrator:" + recipientPhone + ":" + senderPhone
}

// PublishOrchestratorDebounce is THE producer entrypoint for webhook ingest:
// fixed TaskID dedup collapses a rapid burst into one pending job, ProcessIn
// carries the 3 s delay. A duplicate TaskID is silently dropped by the queue
// client (client.go ErrTaskIDConflict swallow) — drop-newest, exactly like
// BullMQ's duplicate-jobId rejection while the old job is pending/active.
func orchJobIdentity(job OrchestratorJob) string {
	if job.MessageID != "" {
		return job.MessageID
	}
	return uuid.NewString()
}

func PublishOrchestratorDebounce(ctx context.Context, pub queue.Publisher, job OrchestratorJob) error {
	return pub.Enqueue(ctx, queue.QOrchestrator, queue.TaskOrchestratorDebounce, job, &queue.EnqueueOpts{
		TaskID:    OrchestratorDebounceTaskID(job.RecipientPhone, job.SenderPhone) + ":" + orchJobIdentity(job),
		ProcessIn: OrchestratorDebounceDelay,
	})
}

// RegisterOrchestrator attaches the debounced-conversation handler. The
// wrapper owns processor-level concerns (decode, startedAt capture,
// completion re-check); HandleDebouncedConversation holds the pipeline.
func RegisterOrchestrator(reg queue.Registrar, deps OrchestratorDeps) {
	reg.Register(queue.TaskOrchestratorDebounce, func(ctx context.Context, payload []byte) error {
		var job OrchestratorJob
		if err := json.Unmarshal(payload, &job); err != nil {
			return fmt.Errorf("orchestrator: decode job payload: %w", err)
		}
		if err := HandleDebouncedConversation(ctx, deps, job); err != nil {
			slog.Error("Orchestrator failed to handle debounced conversation",
				"event", "orchestrator_job_failed",
				"recipientPhone", job.RecipientPhone,
				"senderPhone", job.SenderPhone,
				"err", err)
			// Terminal (§B.2 QOrchestrator MaxRetry:0). Discard rather than
			// archive: the archived task would keep the fixed debounce id
			// reserved and drop every later message from this customer.
			return queue.Discard(err)
		}
		return reenqueueIfNewerInbound(ctx, deps, job, 0)
	})
}

func orchScheduleTurn(ctx context.Context, deps OrchestratorDeps, job OrchestratorJob) error {
	if deps.Publisher == nil {
		return errors.New("orchestrator: publisher required to recover turn")
	}
	return deps.Publisher.Enqueue(ctx, queue.QOrchestrator, queue.TaskOrchestratorDebounce, job, &queue.EnqueueOpts{TaskID: OrchestratorDebounceTaskID(job.RecipientPhone, job.SenderPhone) + ":" + uuid.NewString(), ProcessIn: OrchestratorDebounceDelay})
}

// reenqueueIfNewerInbound ports reenqueueIfNewerMessages
// (orchestrator.processor.ts:63-106): close the debounce drop-window by
// scheduling one more pass under a FRESH timestamped task id when messages
// landed during processing. Errors are swallowed non-fatally (:97-105).
func reenqueueIfNewerInbound(ctx context.Context, deps OrchestratorDeps, job OrchestratorJob, mark int64) error {
	var pending bool
	err := deps.Pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM conversations c JOIN businesses b ON b.id=c.business_id WHERE c.customer_phone=$1 AND b.whatsapp_phone_number_id=$2 AND NOT c.is_escalated_to_human AND c.state!='ESCALATED' AND (c.inbound_version>c.processed_inbound_version OR EXISTS(SELECT 1 FROM inbound_messages i WHERE i.recipient_phone=$2 AND i.sender_phone=$1 AND i.conversation_id IS NULL)))`, job.SenderPhone, job.RecipientPhone).Scan(&pending)
	if err != nil {
		return err
	}
	if !pending {
		return nil
	}

	err = deps.Publisher.Enqueue(ctx, queue.QOrchestrator, queue.TaskOrchestratorDebounce, job, &queue.EnqueueOpts{
		// Fresh jobId required (:59-61) — the fixed key still points at this
		// active run, so reusing it would recreate the very drop we close.
		TaskID:    fmt.Sprintf("%s:%d", OrchestratorDebounceTaskID(job.RecipientPhone, job.SenderPhone), time.Now().UnixMilli()),
		ProcessIn: OrchestratorDebounceDelay,
	})
	if err != nil {
		slog.Warn("Failed to re-enqueue orchestrator after newer inbound (non-blocking)", "err", err)
		return nil
	}
	slog.Info("Re-enqueued orchestrator for messages that arrived during processing",
		"event", "orchestrator_reenqueue",
		"recipientPhone", job.RecipientPhone,
		"senderPhone", job.SenderPhone)
	return nil
}

// ---------------------------------------------------------------------------
// pipeline core
// ---------------------------------------------------------------------------

type orchContext struct {
	businessID     string
	currency       string
	customerID     string
	customerPhone  string
	conversationID string
	state          domain.ConversationState
	escalated      bool
	token          string
	generation     int64
	inboundVersion int64

	// Stealth-CRM personalisation context (Node buildCustomerContext port).
	customerName        string
	profileTotalOrders  int
	profileDeliveryArea string
}

// HandleDebouncedConversation runs one debounced turn through every phase of
// conversation-orchestrator.service.ts:293-324 in source order.
func HandleDebouncedConversation(ctx context.Context, deps OrchestratorDeps, job OrchestratorJob) error {
	oc, ok, err := orchResolveConversationContext(ctx, deps.Pool, job.RecipientPhone, job.SenderPhone)
	if err != nil || !ok {
		return err // unknown recipientPhone → warn+ignore (:331-334)
	}

	token := uuid.NewString()
	err = deps.Pool.QueryRow(ctx, `UPDATE conversations SET processing_token=$2,
 processing_expires_at=CURRENT_TIMESTAMP + interval '2 minutes'
 WHERE id=$1 AND (processing_token IS NULL OR processing_expires_at < CURRENT_TIMESTAMP)
 RETURNING processing_generation,inbound_version`, oc.conversationID, token).Scan(&oc.generation, &oc.inboundVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return orchScheduleTurn(ctx, deps, job)
	}
	if err != nil {
		return err
	}
	oc.token = token
	defer func() {
		_, _ = deps.Pool.Exec(context.WithoutCancel(ctx), `UPDATE conversations SET processing_token=NULL,processing_expires_at=NULL WHERE id=$1 AND processing_token=$2`, oc.conversationID, token)
	}()
	var processed int64
	if err := deps.Pool.QueryRow(ctx, `SELECT processed_inbound_version FROM conversations WHERE id=$1`, oc.conversationID).Scan(&processed); err != nil {
		return err
	}
	if processed >= oc.inboundVersion {
		return nil
	}
	// Keep the lease alive without pinning a pool connection across provider calls.
	heartbeatCtx, stopHeartbeat := context.WithCancel(ctx)
	defer stopHeartbeat()
	go func() {
		ticker := time.NewTicker(20 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatCtx.Done():
				return
			case <-ticker.C:
				_, _ = deps.Pool.Exec(heartbeatCtx, `UPDATE conversations SET processing_expires_at=CURRENT_TIMESTAMP + interval '2 minutes' WHERE id=$1 AND processing_token=$2`, oc.conversationID, token)
			}
		}
	}()
	latest, err := orchLatestMessage(ctx, deps.Pool, oc.conversationID)
	if err != nil {
		return err
	}

	textContent, imageURL, escalated, err := orchProcessMediaPayload(ctx, deps, oc.conversationID, latest)
	if err != nil || escalated {
		return err
	}

	proceed, err := orchEnforceSafetyGuardrails(ctx, deps, oc, textContent)
	if err != nil || !proceed {
		return err
	}

	history, err := orchFetchConversationHistory(ctx, deps.Pool, oc.conversationID)
	if err != nil {
		return err
	}

	err = orchGenerateAndHandleLlmResponse(ctx, deps, oc, latest, textContent, imageURL, history)
	if err != nil {
		if scheduleErr := orchScheduleTurn(ctx, deps, job); scheduleErr != nil {
			return errors.Join(err, scheduleErr)
		}
	}
	return err
}

// orchResolveConversationContext ports resolveConversationContext
// (:326-384): find business by whatsapp phone id; upsert customer with
// nested profile create on first contact and lastContactAt bump; upsert
// conversation keyed (businessId, customerPhone); backfill orphan inbounds.
func orchResolveConversationContext(ctx context.Context, pool *pgxpool.Pool, recipientPhone, senderPhone string) (orchContext, bool, error) {
	var oc orchContext
	var currency *string
	err := pool.QueryRow(ctx,
		`SELECT id, currency FROM businesses WHERE whatsapp_phone_number_id = $1`, recipientPhone).
		Scan(&oc.businessID, &currency)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		slog.Warn("No business found for recipientPhone. Ignoring.", "recipientPhone", recipientPhone)
		return oc, false, nil
	case err != nil:
		return oc, false, fmt.Errorf("orchestrator: lookup business %s: %w", recipientPhone, err)
	}
	oc.currency = orchDeref(currency, "GHS")
	oc.customerPhone = senderPhone

	// Stealth CRM customer capture (:338-356): create-with-profile on first
	// contact, bump lastContactAt on repeats. ON CONFLICT DO UPDATE is the
	// upsert-race shield the source cites (:340-342). CURRENT_TIMESTAMP keeps
	// the three stamps on the DB clock (same statement ⇒ same instant).
	oc.customerID = uuid.NewString()
	var custName, channel pgtype.Text
	err = pool.QueryRow(ctx,
		`INSERT INTO customers
		   (id, business_id, phone, acquisition_channel, first_contact_at, last_contact_at, updated_at)
		 VALUES ($1, $2, $3, 'organic', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
		 ON CONFLICT (business_id, phone)
		 DO UPDATE SET last_contact_at = EXCLUDED.last_contact_at, updated_at = CURRENT_TIMESTAMP
		 RETURNING id, name, acquisition_channel`,
		oc.customerID, oc.businessID, senderPhone).Scan(&oc.customerID, &custName, &channel)
	if err != nil {
		return oc, false, fmt.Errorf("orchestrator: upsert customer: %w", err)
	}
	if custName.Valid {
		oc.customerName = custName.String
	}
	// Acquisition attribution: the customer's first message that carried a
	// referral (click-to-WhatsApp ad or post) decides the channel. Skipped once
	// a real channel is recorded — the update is write-once.
	if !channel.Valid || channel.String == "organic" {
		if err := orchCaptureAcquisitionChannel(ctx, pool, oc.customerID, recipientPhone, senderPhone); err != nil {
			return oc, false, err
		}
	}
	// Nested profile create only runs on first contact (:353).
	if _, err := pool.Exec(ctx,
		`INSERT INTO customer_profiles (id, customer_id, updated_at)
		 VALUES ($1, $2, CURRENT_TIMESTAMP)
		 ON CONFLICT (customer_id) DO NOTHING`,
		uuid.NewString(), oc.customerID); err != nil {
		return oc, false, fmt.Errorf("orchestrator: ensure customer profile: %w", err)
	}
	// Personalisation read (Node's include:{profile:true} on the same
	// upsert): totalOrders gates the order-history lines, deliveryArea feeds
	// the "known delivery area" suggestion.
	var deliveryArea pgtype.Text
	if err := pool.QueryRow(ctx,
		`SELECT total_orders, delivery_area FROM customer_profiles WHERE customer_id = $1`,
		oc.customerID).Scan(&oc.profileTotalOrders, &deliveryArea); err != nil {
		return oc, false, fmt.Errorf("orchestrator: read customer profile: %w", err)
	}
	if deliveryArea.Valid {
		oc.profileDeliveryArea = deliveryArea.String
	}

	// Conversation upsert keyed [businessId,customerPhone] (:359-374).
	err = pool.QueryRow(ctx,
		`INSERT INTO conversations
		   (id, business_id, customer_id, customer_phone, state, is_escalated_to_human, updated_at)
		 VALUES ($1, $2, $3, $4, 'LEAD', false, CURRENT_TIMESTAMP)
		 ON CONFLICT (business_id, customer_phone)
		 DO UPDATE SET customer_id = EXCLUDED.customer_id, updated_at = CURRENT_TIMESTAMP
		 RETURNING id, state, is_escalated_to_human`,
		uuid.NewString(), oc.businessID, oc.customerID, senderPhone).
		Scan(&oc.conversationID, &oc.state, &oc.escalated)
	if err != nil {
		return oc, false, fmt.Errorf("orchestrator: upsert conversation: %w", err)
	}

	// Backfill messages captured before the business was resolved (:376-381).
	if _, err := pool.Exec(ctx,
		`UPDATE inbound_messages SET business_id = $3, conversation_id = $4
		 WHERE recipient_phone = $1 AND sender_phone = $2 AND business_id IS NULL`,
		recipientPhone, senderPhone, oc.businessID, oc.conversationID); err != nil {
		return oc, false, fmt.Errorf("orchestrator: backfill inbound links: %w", err)
	}
	return oc, true, nil
}

// orchCaptureAcquisitionChannel finds the earliest referral-bearing inbound
// message from this sender to this business number and records the channel.
func orchCaptureAcquisitionChannel(ctx context.Context, pool *pgxpool.Pool, customerID, recipientPhone, senderPhone string) error {
	var raw []byte
	err := pool.QueryRow(ctx,
		`SELECT raw_payload->'referral' FROM inbound_messages
		  WHERE recipient_phone = $1 AND sender_phone = $2
		    AND jsonb_typeof(raw_payload->'referral') = 'object'
		  ORDER BY "timestamp" ASC LIMIT 1`, recipientPhone, senderPhone).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("orchestrator: referral lookup: %w", err)
	}
	var referral map[string]any
	if err := json.Unmarshal(raw, &referral); err != nil {
		return nil // malformed referral: nothing to attribute
	}
	_, err = crmUpdateAcquisitionChannel(ctx, pool, customerID, AcquisitionChannelFromReferral(referral))
	return err
}

type orchLatest struct {
	whatsappID  string
	messageType string // raw_payload.type ("text"/"audio"/"image"/…)
	textContent string
	rawPayload  map[string]any
}

func orchLatestMessage(ctx context.Context, pool *pgxpool.Pool, conversationID string) (*orchLatest, error) {
	var (
		m    orchLatest
		raw  []byte
		kind *string
	)
	err := pool.QueryRow(ctx,
		`SELECT COALESCE(whatsapp_message_id,''), COALESCE(text_content,''),
		        raw_payload::text, raw_payload->>'type'
		 FROM inbound_messages WHERE conversation_id = $1
		 ORDER BY "timestamp" DESC, created_at DESC, id DESC LIMIT 1`, conversationID).
		Scan(&m.whatsappID, &m.textContent, &raw, &kind)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return nil, nil // nothing yet → empty-text turn, like the source
	case err != nil:
		return nil, fmt.Errorf("orchestrator: latest inbound for %s: %w", conversationID, err)
	}
	if kind != nil {
		m.messageType = *kind
		m.rawPayload = map[string]any{}
		if len(raw) > 0 {
			_ = json.Unmarshal(raw, &m.rawPayload)
		}
	}
	return &m, nil
}

// orchProcessMediaPayload ports processMediaPayload (:386-444). Media
// collaborators are optional; without them a media turn follows the source's
// MEDIA_PROCESSING_FAILED escalation branch verbatim.
func orchProcessMediaPayload(ctx context.Context, deps OrchestratorDeps, conversationID string, latest *orchLatest) (textContent, imageURL string, escalated bool, err error) {
	if latest == nil {
		return "", "", false, nil
	}
	textContent = latest.textContent
	mediaType := latest.messageType
	if mediaType != "audio" && mediaType != "image" {
		return textContent, "", false, nil
	}

	mediaID := ""
	if body, ok := latest.rawPayload[mediaType].(map[string]any); ok {
		mediaID, _ = body["id"].(string)
	}

	escalateBranch := func(reason, notice string) (string, string, bool, error) {
		if err := orchEscalate(ctx, deps, conversationID, reason, notice); err != nil {
			return "", "", false, err
		}
		return "", "", true, nil
	}

	if deps.Media == nil || mediaID == "" { // :400-403 mediaId guard / no service
		slog.Error("Failed to process media", "conversationId", conversationID)
		return escalateBranch(orchMediaFailReason, orchMediaFailMsg)
	}

	buffer, dlErr := deps.Media.Download(ctx, mediaID)
	if dlErr == nil && mediaType == "audio" && orchestrator.ShouldEscalateAudio(len(buffer)) { // :408-421
		slog.Info("Audio voice note too long. Escalating...", "conversationId", conversationID)
		return escalateBranch(orchAudioLongReason, orchAudioLongMsg)
	}
	if dlErr == nil && mediaType == "audio" { // :423
		textContent, dlErr = deps.Media.Transcribe(ctx, buffer)
	} else if dlErr == nil && mediaType == "image" { // :424-426
		imageURL = "data:image/jpeg;base64," + base64.StdEncoding.EncodeToString(buffer)
	}
	if dlErr != nil { // :427-440
		slog.Error("Failed to process media", "conversationId", conversationID, "err", dlErr)
		return escalateBranch(orchMediaFailReason, orchMediaFailMsg)
	}
	if mediaType == "audio" && latest.whatsappID != "" {
		// The LLM's message history is rebuilt from inbound_messages, where a
		// voice note has no text — so without this the model never sees what
		// the customer said (the transcript only reached catalog retrieval and
		// the safety check). Persisting it also shows the words in the inbox.
		if _, err := deps.Pool.Exec(ctx,
			`UPDATE inbound_messages SET text_content = $2
			 WHERE whatsapp_message_id = $1 AND text_content IS NULL`,
			latest.whatsappID, textContent); err != nil {
			return "", "", false, fmt.Errorf("orchestrator: persist voice note transcript: %w", err)
		}
	}
	return textContent, imageURL, false, nil
}

// orchEnforceSafetyGuardrails ports enforceSafetyGuardrails (:446-475):
// an already-escalated conversation pauses automation entirely; a keyword hit
// sets isEscalatedToHuman=true + escalationReason=KEYWORD_MATCH and enqueues
// the connecting message — the STATE column is untouched (flag-only, exactly
// like low-confidence), then automation stops before history/LLM.
func orchEnforceSafetyGuardrails(ctx context.Context, deps OrchestratorDeps, oc orchContext, textContent string) (bool, error) {
	if oc.escalated {
		slog.Info("Conversation is paused for human agent. Skipping automation.",
			"conversationId", oc.conversationID)
		return false, nil
	}
	if domain.RequiresEscalation(textContent) {
		slog.Info("Escalation triggered by keyword", "conversationId", oc.conversationID)
		if err := orchSetEscalated(ctx, deps.Pool, oc.conversationID, orchKeywordReason); err != nil {
			return false, err
		}
		_ = EnqueuePush(ctx, deps.Publisher, PushJobPayload{
			BusinessID: oc.businessID,
			Title:      "Urgent: Customer Escalation 🚨",
			Body:       "Customer flagged safety keyword. AI paused — tap to take over.",
			Sound:      "default",
			ChannelID:  "handoffs",
			Priority:   "high",
			Data: map[string]any{
				"type":     "HANDOFF_ESCALATED",
				"version":  "1.0",
				"entityId": oc.conversationID,
				"url":      "/inbox/" + oc.conversationID,
				"metadata": map[string]any{
					"conversationId": oc.conversationID,
					"triggerReason":  "safety_keyword",
				},
			},
		})
		// :464-469 — connecting message goes through enqueueOutboundMessage,
		// i.e. subject to the 24h window like every free-form reply.
		if err := orchEnqueueOutboundText(ctx, deps, oc.businessID, oc.conversationID, orchConnectingMsg); err != nil {
			return false, err
		}
		return false, nil
	}
	return true, nil
}

// orchFetchConversationHistory ports fetchConversationHistory (:477-509):
// last 10 inbound (by timestamp desc) + last 10 outbound (by createdAt desc)
// within the active 24h window, merged sorted ascending, sliced to the last 10,
// pruned across inactivity session gaps (> 2h) and post-payment boundaries,
// THEN empty-filtered (an empty message inside the newest ten still burns its
// budget slot), mapped to single-text-part chat messages.
func orchFetchConversationHistory(ctx context.Context, pool *pgxpool.Pool, conversationID string) ([]orchestrator.ChatMessage, error) {
	type item struct {
		role    string
		content string
		at      int64
	}

	since := time.Now().UTC().Add(-orch24hWindow)

	// Paid order boundary: messages prior to the completion of the latest PAID order
	// belong to the completed transaction and must not leak into active history.
	var latestPaidAt pgtype.Timestamp
	err := pool.QueryRow(ctx,
		`SELECT MAX(updated_at) FROM orders
		 WHERE (conversation_id = $1 OR customer_id = (SELECT customer_id FROM conversations WHERE id = $1))
		   AND status IN ('PAID', 'PROCESSING', 'SHIPPED', 'DELIVERED')`,
		conversationID).Scan(&latestPaidAt)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("orchestrator: latest paid order lookup: %w", err)
	}
	if latestPaidAt.Valid && latestPaidAt.Time.After(since) {
		since = latestPaidAt.Time
	}

	inRows, err := pool.Query(ctx,
		`SELECT COALESCE(text_content,''), "timestamp" FROM inbound_messages
		 WHERE conversation_id = $1 AND "timestamp" > $2
		 ORDER BY "timestamp" DESC LIMIT $3`,
		conversationID, since, orchHistoryPerSide)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: inbound history: %w", err)
	}
	var history []item
	for inRows.Next() {
		var content string
		var ts time.Time
		if err := inRows.Scan(&content, &ts); err != nil {
			inRows.Close()
			return nil, fmt.Errorf("orchestrator: scan inbound history: %w", err)
		}
		history = append(history, item{role: "user", content: content, at: ts.UnixMilli()})
	}
	inRows.Close()
	if err := inRows.Err(); err != nil {
		return nil, fmt.Errorf("orchestrator: inbound history rows: %w", err)
	}

	outRows, err := pool.Query(ctx,
		`SELECT COALESCE(text_content,''), created_at FROM outbound_messages
		 WHERE conversation_id = $1 AND status = 'sent' AND created_at > $2
		   AND text_content NOT LIKE '✅ Payment of % received%'
		   AND text_content NOT LIKE '%Tap the link below to pay securely%'
		   AND template_name IS NULL
		 ORDER BY created_at DESC LIMIT $3`,
		conversationID, since, orchHistoryPerSide)
	if err != nil {
		return nil, fmt.Errorf("orchestrator: outbound history: %w", err)
	}
	for outRows.Next() {
		var content string
		var ts time.Time
		if err := outRows.Scan(&content, &ts); err != nil {
			outRows.Close()
			return nil, fmt.Errorf("orchestrator: scan outbound history: %w", err)
		}
		content = stripInternalProductIDs(content)
		history = append(history, item{role: "assistant", content: content, at: ts.UnixMilli()})
	}
	outRows.Close()
	if err := outRows.Err(); err != nil {
		return nil, fmt.Errorf("orchestrator: outbound history rows: %w", err)
	}

	sort.Slice(history, func(i, j int) bool { return history[i].at < history[j].at })
	if len(history) > orchHistoryPerSide {
		history = history[len(history)-orchHistoryPerSide:] // :505-506 slice(-10)
	}

	// Inactivity gap: if there is an inactivity gap > orchSessionInactivityGap
	// between consecutive messages, prune all messages prior to the latest gap.
	if len(history) > 1 {
		lastGapIdx := -1
		for i := 1; i < len(history); i++ {
			if time.Duration(history[i].at-history[i-1].at)*time.Millisecond > orchSessionInactivityGap {
				lastGapIdx = i
			}
		}
		if lastGapIdx > 0 {
			history = history[lastGapIdx:]
		}
	}

	messages := make([]orchestrator.ChatMessage, 0, len(history))
	for _, h := range history {
		if strings.TrimSpace(h.content) == "" { // :507 filter AFTER slice
			continue
		}
		messages = append(messages, orchestrator.ChatMessage{
			Role:  h.role,
			Parts: []orchestrator.MessagePart{{Type: "text", Text: h.content}},
		})
	}
	return messages, nil
}

// FetchConversationHistory is the exported wrapper around orchFetchConversationHistory for testing.
func FetchConversationHistory(ctx context.Context, pool *pgxpool.Pool, conversationID string) ([]orchestrator.ChatMessage, error) {
	return orchFetchConversationHistory(ctx, pool, conversationID)
}

// StripInternalProductIDs is the exported wrapper around stripInternalProductIDs for testing.
func StripInternalProductIDs(s string) string {
	return stripInternalProductIDs(s)
}

// SyncCatalogPricesInHistory is the exported wrapper around syncCatalogPricesInHistory for testing.
func SyncCatalogPricesInHistory(history []orchestrator.ChatMessage, catalogContext string) []orchestrator.ChatMessage {
	return syncCatalogPricesInHistory(history, catalogContext)
}

var shortCourtesyWords = map[string]bool{
	"ok": true, "okay": true, "yes": true, "yeah": true, "yep": true,
	"sure": true, "no": true, "nope": true, "thanks": true, "thank you": true,
	"great": true, "perfect": true, "noted": true, "received": true,
}

// ResolveCatalogSearchText enriches short follow-up inquiries (e.g. "Confirm price.",
// "How much?", "Is it available?") with context from preceding conversation turns so
// semantic catalog retrieval finds the referenced product rather than failing on
// the short phrase.
func ResolveCatalogSearchText(textContent string, history []orchestrator.ChatMessage) string {
	trimmed := strings.TrimSpace(textContent)
	words := strings.Fields(trimmed)
	// If the customer message already has substantial detail (> 5 words), do not mutate.
	if len(words) > 5 || len(history) == 0 {
		return textContent
	}

	endIdx := len(history) - 1
	// If the latest message in history matches the current turn, step back to previous turns.
	if endIdx >= 0 && len(history[endIdx].Parts) > 0 && strings.TrimSpace(history[endIdx].Parts[0].Text) == trimmed {
		endIdx--
	}

	for i := endIdx; i >= 0; i-- {
		for _, part := range history[i].Parts {
			if part.Type != "text" {
				continue
			}
			text := strings.TrimSpace(part.Text)
			if text == "" {
				continue
			}
			// Skip filler courtesy acknowledgments that don't add product context.
			normalized := strings.ToLower(strings.Trim(text, "!.?, \t\r\n"))
			if shortCourtesyWords[normalized] {
				continue
			}
			return text + " " + trimmed
		}
	}

	return textContent
}

var (
	reInternalProductID = regexp.MustCompile(`(?i)\s*\[ID:\s*[^\]]+\]`)
	reCatalogLine       = regexp.MustCompile(`(?m)^\[ID:\s*([^\]]+)\]\s*(.*?)\s*[—-]\s*((?:GH₵|GHS|¢|\$|₦)\s*[\d,]+(?:\.\d{2})?)`)
	rePricePattern      = regexp.MustCompile(`(?:GH₵|GHS|¢|\$|₦)\s*[\d,]+(?:\.\d{2})?`)
)

// stripInternalProductIDs removes internal product tags such as [ID: abc123] from
// text, cleaning up any resulting redundant whitespace.
func stripInternalProductIDs(s string) string {
	s = reInternalProductID.ReplaceAllString(s, "")
	for strings.Contains(s, "  ") {
		s = strings.ReplaceAll(s, "  ", " ")
	}
	return strings.TrimSpace(s)
}

type catalogItem struct {
	id    string
	name  string
	price string
}

func parseCatalogItems(catalogContext string) []catalogItem {
	matches := reCatalogLine.FindAllStringSubmatch(catalogContext, -1)
	if len(matches) == 0 {
		return nil
	}
	items := make([]catalogItem, 0, len(matches))
	for _, m := range matches {
		items = append(items, catalogItem{
			id:    strings.TrimSpace(m[1]),
			name:  strings.TrimSpace(m[2]),
			price: strings.TrimSpace(m[3]),
		})
	}
	return items
}

// updateProductPriceInText updates any price quoted near productName in text to livePrice.
func updateProductPriceInText(text, productName, livePrice string) string {
	if livePrice == "" {
		return text
	}
	quotedName := regexp.QuoteMeta(productName)

	// Pattern 1: Product name followed by old price, e.g. "Human Hair Bundle is GH₵4"
	reAfter := regexp.MustCompile(`(?i)(` + quotedName + `[^\n.?!]*?)(?:GH₵|GHS|¢|\$|₦)\s*[\d,]+(?:\.\d{2})?`)
	if reAfter.MatchString(text) {
		return reAfter.ReplaceAllString(text, "${1}"+livePrice)
	}

	// Pattern 2: Old price followed by product name, e.g. "GH₵4 for Human Hair Bundle"
	reBefore := regexp.MustCompile(`(?i)(?:GH₵|GHS|¢|\$|₦)\s*[\d,]+(?:\.\d{2})?([^\n.?!]*?` + quotedName + `)`)
	if reBefore.MatchString(text) {
		return reBefore.ReplaceAllString(text, livePrice+"${1}")
	}

	// Pattern 3: If message mentions the product and has only a single price, update that price
	prices := rePricePattern.FindAllString(text, -1)
	if len(prices) == 1 {
		return strings.Replace(text, prices[0], livePrice, 1)
	}

	return text
}

// syncCatalogPricesInHistory reconciles prices in assistant messages with the live catalog
// and strips internal technical IDs ([ID: xxx]) so the LLM is never autoregressively
// anchored to stale quotes or technical IDs.
func syncCatalogPricesInHistory(history []orchestrator.ChatMessage, catalogContext string) []orchestrator.ChatMessage {
	if len(history) == 0 {
		return history
	}
	items := parseCatalogItems(catalogContext)

	result := make([]orchestrator.ChatMessage, len(history))
	for i, msg := range history {
		if msg.Role != "assistant" {
			result[i] = msg
			continue
		}

		newParts := make([]orchestrator.MessagePart, len(msg.Parts))
		for j, part := range msg.Parts {
			if part.Type != "text" {
				newParts[j] = part
				continue
			}
			text := part.Text

			// Synchronize prices for each catalog item referenced in this assistant turn
			for _, item := range items {
				nameLower := strings.ToLower(item.name)
				idLower := strings.ToLower(item.id)
				textLower := strings.ToLower(text)

				if strings.Contains(textLower, nameLower) || (item.id != "" && strings.Contains(textLower, idLower)) {
					text = updateProductPriceInText(text, item.name, item.price)
				}
			}

			// Strip technical product IDs
			text = stripInternalProductIDs(text)

			newParts[j] = orchestrator.MessagePart{
				Type:     part.Type,
				Text:     text,
				ImageURL: part.ImageURL,
			}
		}
		result[i] = orchestrator.ChatMessage{
			Role:  msg.Role,
			Parts: newParts,
		}
	}
	return result
}

// orchGenerateAndHandleLlmResponse ports generateAndHandleLlmResponse
// (:511-644): catalog context, already-shown context, LLM call, then the
// response-handling phases in source order.
func orchGenerateAndHandleLlmResponse(ctx context.Context, deps OrchestratorDeps, oc orchContext, latest *orchLatest, textContent, imageURL string, history []orchestrator.ChatMessage) error {
	catalogContext := ""
	if deps.Catalog != nil {
		catalogSearchText := ResolveCatalogSearchText(textContent, history)
		cc, err := deps.Catalog(ctx, oc.businessID, catalogSearchText, oc.currency, imageURL)
		if err != nil {
			slog.Error("Failed to retrieve context", "err", err)
			catalogContext = "Catalog retrieval failed.\n" // retriever catch-branch
		} else {
			catalogContext = cc
		}
	}

	alreadyShown, err := orchAlreadyShownProducts(ctx, deps.Pool, oc.conversationID)
	if err != nil {
		return err
	}
	shownImagesCtx := orchBuildShownImagesContext(alreadyShown)

	// Only worth the extra query for a customer who has actually ordered
	// before — a brand-new lead has no history to personalise with.
	favoriteProduct := ""
	if oc.profileTotalOrders > 0 {
		favoriteProduct, err = orchFavoriteProduct(ctx, deps.Pool, oc.customerID)
		if err != nil {
			return err
		}
	}
	customerContextCtx := orchBuildCustomerContext(oc, favoriteProduct)

	// Synchronize any outdated price quotes in assistant history with live catalog prices
	// and strip internal product IDs so the LLM is never anchored to stale pricing or technical IDs.
	history = syncCatalogPricesInHistory(history, catalogContext)

	paymentMethods := orchCurrencyFor(oc.currency).PaymentMethods
	req := orchestrator.GenerateRequest{
		System: orchestrator.SystemPrompt(orchestrator.PromptParams{
			ConversationState: string(oc.state),
			PaymentMethods:    paymentMethods,
			CatalogBlock:      catalogContext,
			ShownBlock:        shownImagesCtx + customerContextCtx,
		}),
		Messages: history,
	}
	if imageURL != "" {
		attachImageToLastUserTurn(req.Messages, imageURL) // T8.14 multimodal assembly
	}

	resp, err := deps.LLM.GenerateObject(ctx, req)
	if err != nil {
		return fmt.Errorf("orchestrator: llm generate: %w", err)
	}
	return pgx.BeginFunc(ctx, deps.Pool, func(tx pgx.Tx) error {
		var generation, version int64
		var escalated bool
		var state string
		var token *string
		if err := tx.QueryRow(ctx, `SELECT processing_generation,inbound_version,is_escalated_to_human,state,processing_token FROM conversations WHERE id=$1 FOR UPDATE`, oc.conversationID).Scan(&generation, &version, &escalated, &state, &token); err != nil {
			return err
		}
		if escalated || state == "ESCALATED" {
			return nil
		}
		if oc.token != "" && (token == nil || *token != oc.token || generation != oc.generation || version != oc.inboundVersion || state != string(oc.state)) {
			return errors.New("orchestrator: stale conversation turn")
		}
		deps.db = tx
		deps.Publisher = orchEventPublisher{tx: tx, turnID: oc.token}
		if err := orchCommitResponse(ctx, deps, tx, oc, latest, resp, alreadyShown); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `UPDATE conversations SET processed_inbound_version=$2 WHERE id=$1`, oc.conversationID, version)
		return err
	})
}

func orchCommitResponse(ctx context.Context, deps OrchestratorDeps, tx pgx.Tx, oc orchContext, latest *orchLatest, resp orchestrator.LlmResponse, alreadyShown map[string]string) error {
	slog.Info("LLM decision",
		"intent", resp.Intent,
		"internal_confidence", resp.InternalConfidence,
		"send_product_image_ids", strings.Join(resp.SendProductImageIDs, ","))

	// Low confidence → FLAG-ONLY escalation (:539-552): flag + reason +
	// connecting message + early return. No transition, no images, no reply,
	// no CRM emission.
	if resp.InternalConfidence < orchConfidenceFloor {
		slog.Info("Low confidence. Escalating...", "confidence", resp.InternalConfidence)
		if err := orchSetEscalated(ctx, deps.database(), oc.conversationID, orchLowConfReason); err != nil {
			return err
		}
		_ = EnqueuePush(ctx, deps.Publisher, PushJobPayload{
			BusinessID: oc.businessID,
			Title:      "Human Support Requested 💬",
			Body:       "AI assistant escalated conversation to human agent.",
			Sound:      "default",
			ChannelID:  "handoffs",
			Priority:   "high",
			Data: map[string]any{
				"type":     "HANDOFF_REQUESTED",
				"version":  "1.0",
				"entityId": oc.conversationID,
				"url":      "/inbox/" + oc.conversationID,
				"metadata": map[string]any{
					"conversationId": oc.conversationID,
					"triggerReason":  "low_confidence",
				},
			},
		})
		return orchEnqueueOutboundText(ctx, deps, oc.businessID, oc.conversationID, orchConnectingMsg)
	}

	// Images go out BEFORE the text reply (:554-575), under the deterministic
	// explicit-request-only gate (:217-240).
	imageIDsToSend := orchGateProductImageIDs(resp.SendProductImageIDs, resp.CustomerRequestedImages, alreadyShown, oc.conversationID)
	for _, shortID := range imageIDsToSend {
		if err := orchSendProductImage(ctx, deps, oc, shortID); err != nil {
			return err
		}
	}

	resp.ReplyText = stripInternalProductIDs(resp.ReplyText)
	if err := orchEnqueueOutboundText(ctx, deps, oc.businessID, oc.conversationID, resp.ReplyText); err != nil {
		return err
	}

	current := oc.state
	newState := domain.ConversationState("")
	hasNew := false
	switch resp.Intent {
	case "checkout_request": // (:597-601)
		switch current {
		case domain.StateLead, domain.StateBrowsing, domain.StateSupport:
			newState, hasNew = domain.StateCheckout, true
		case domain.StatePaid, domain.StateCancelled:
			// Reorder: a completed/cancelled customer restarts at BROWSING
			// before reaching CHECKOUT on a later turn.
			newState, hasNew = domain.StateBrowsing, true
		}
	case "product_inquiry", "image_match": // (:602-605)
		switch current {
		case domain.StateLead, domain.StateSupport, domain.StatePaid, domain.StateCancelled:
			newState, hasNew = domain.StateBrowsing, true
		}
	case "support_faq", "complaint": // (:606-610)
		switch current {
		case domain.StateLead, domain.StateBrowsing, domain.StateCheckout, domain.StatePaid, domain.StateCancelled:
			newState, hasNew = domain.StateSupport, true
		}
	}
	if hasNew && newState != current { // (:613-624) WITH SOURCE GUARDS
		ok, err := domain.TransitionTx(ctx, tx, oc.conversationID, current, newState)
		if err != nil {
			return err
		}
		if !ok {
			slog.Warn("State transition rejected",
				"from", current, "to", newState, "conversationId", oc.conversationID)
		}
	}

	// Stealth CRM enrichment (:626-643) — MUST NOT block the reply; failures
	// logged and swallowed. Order creation is a separate checkout job: this
	// signal only carries profile/name/opt-in enrichment.
	crmJob := orchCRMSignalJob(oc, latest, resp)
	if err := deps.Publisher.Enqueue(ctx, queue.QCRMMaterialiser, queue.TaskCRMProcess, crmJob, nil); err != nil {
		slog.Warn("Failed to emit CRM signals (non-blocking)", "err", err)
	}

	// Checkout: when the turn confirmed an order, fan out to the checkout
	// pipeline (order + state flip + order.created), which owns the
	// CHECKOUT -> INVOICING transition and the one-order-at-a-time guard.
	if resp.CrmSignals.OrderConfirmed && len(resp.CrmSignals.DetectedItems) > 0 {
		// INVARIANT: An order cannot be confirmed from a PAID or INVOICING conversation in the same turn.
		// A completed or awaiting-payment customer saying "Great!!" or "Okay" must not create an order.
		if oc.state == domain.StatePaid || oc.state == domain.StateInvoicing {
			slog.Warn("Ignoring order_confirmed signal on post-order state",
				"conversationId", oc.conversationID,
				"currentState", oc.state)
		} else {
			q := gen.New(deps.database())
			var orderIntentID *string

			// Check for an active order intent awaiting confirmation
			activeIntent, err := q.GetActiveOrderIntent(ctx, oc.conversationID)
			if err == nil {
				orderIntentID = &activeIntent.ID
			} else if !errors.Is(err, pgx.ErrNoRows) {
				slog.Error("Failed to check active order intent", "err", err, "conversationId", oc.conversationID)
			}

			if orderIntentID == nil {
				slog.Warn("Ignoring confirmation without a previously staged intent", "conversationId", oc.conversationID)
				return nil
			}
			if latest == nil || activeIntent.SourceMessageID.String == latest.whatsappID {
				return nil
			}
			tag, cerr := deps.database().Exec(ctx, `UPDATE order_intents SET status='CONFIRMED',updated_at=CURRENT_TIMESTAMP WHERE id=$1 AND status='AWAITING_CONFIRMATION' AND expires_at>CURRENT_TIMESTAMP`, *orderIntentID)
			if cerr != nil {
				return cerr
			}
			if tag.RowsAffected() != 1 {
				return nil
			}

			checkoutJob := orchCheckoutJob(oc, latest, resp)
			checkoutJob.OrderIntentID = orderIntentID
			if err := deps.Publisher.Enqueue(ctx, queue.QCheckout, queue.TaskCheckout, checkoutJob, nil); err != nil {
				slog.Warn("Failed to emit checkout job (non-blocking)", "err", err)
			}
		}
	} else if !resp.CrmSignals.OrderConfirmed && len(resp.CrmSignals.DetectedItems) > 0 &&
		(oc.state == domain.StateBrowsing || oc.state == domain.StateCheckout || oc.state == domain.StateSupport || oc.state == domain.StateLead) {
		// Staging turn: customer has items detected and bot is discussing or summarizing order details.
		// Stage or update the order_intent with 15-minute expiry so subsequent confirmation is valid.
		q := gen.New(deps.database())
		intentID := uuid.NewString()
		fulfillment := gen.FulfillmentTypeDELIVERY
		if resp.CrmSignals.FulfillmentChoice != nil && *resp.CrmSignals.FulfillmentChoice == "pickup" {
			fulfillment = gen.FulfillmentTypePICKUP
		}
		var locID pgtype.Text
		if resp.CrmSignals.PickupLocationID != nil {
			locID = pgtype.Text{String: *resp.CrmSignals.PickupLocationID, Valid: true}
		}
		itemsJSON, _ := json.Marshal(resp.CrmSignals.DetectedItems)
		source := ""
		if latest != nil {
			source = latest.whatsappID
		}
		if _, serr := q.StageOrderIntent(ctx, gen.StageOrderIntentParams{
			ID:              intentID,
			BusinessID:      oc.businessID,
			CustomerID:      oc.customerID,
			ConversationID:  oc.conversationID,
			TotalAmount:     decimal.Zero,
			Currency:        oc.currency,
			FulfillmentType: fulfillment,
			LocationID:      locID,
			DeliveryAddress: pgtype.Text{},
			Items:           itemsJSON,
			SourceMessageID: crmText(source),
			ExpiresAt:       pgtype.Timestamp{Time: time.Now().UTC().Add(15 * time.Minute), Valid: true},
		}); serr != nil {
			slog.Warn("Failed to stage order intent (non-blocking)", "err", serr)
		}
	}
	return nil
}

// attachImageToLastUserTurn ports llm-client.service.ts:96-108: the inbound
// photo rides on the LAST user message as a second content part.
func attachImageToLastUserTurn(messages []orchestrator.ChatMessage, dataURL string) {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Role != "user" {
			continue
		}
		text := ""
		for _, p := range messages[i].Parts {
			if p.Type == "text" {
				text = p.Text
				break
			}
		}
		messages[i].Parts = []orchestrator.MessagePart{
			{Type: "text", Text: text},
			{Type: "image", ImageURL: dataURL},
		}
		return
	}
}

// Jobs are committed with the turn, then the shared event dispatcher delivers them.
type orchEventPublisher struct {
	tx     pgx.Tx
	turnID string
}

func (p orchEventPublisher) Enqueue(ctx context.Context, q, task string, payload any, _ *queue.EnqueueOpts) error {
	eventType := ""
	switch task {
	case queue.TaskCRMProcess:
		eventType = "conversation.crm.requested"
	case queue.TaskCheckout:
		eventType = "conversation.checkout.requested"
	case queue.TaskOutboundSend:
		eventType = "conversation.outbound.requested"
	case queue.TaskPushSend:
		eventType = "conversation.push.requested"
	default:
		return fmt.Errorf("orchestrator: unsupported durable task %s", task)
	}
	_, err := events.Insert(ctx, p.tx, events.Event{AggregateType: "conversation-turn", AggregateID: p.turnID + ":" + uuid.NewString(), Type: eventType, Payload: payload})
	return err
}

// SweepConversationTurns recovers committed inbound turns after a worker crash
// or publication outage. Processing leases and watermarks make duplicate tasks safe.
func SweepConversationTurns(ctx context.Context, deps Deps) error {
	rows, err := deps.Pool.Query(ctx, `SELECT b.whatsapp_phone_number_id,c.customer_phone,c.inbound_version FROM conversations c JOIN businesses b ON b.id=c.business_id WHERE c.processed_inbound_version<c.inbound_version AND NOT c.is_escalated_to_human AND c.state!='ESCALATED' AND (c.processing_token IS NULL OR c.processing_expires_at<CURRENT_TIMESTAMP) LIMIT 100`)
	if err != nil {
		return err
	}
	type pending struct {
		recipient, sender string
		version           int64
	}
	var jobs []pending
	for rows.Next() {
		var j pending
		if err := rows.Scan(&j.recipient, &j.sender, &j.version); err != nil {
			rows.Close()
			return err
		}
		jobs = append(jobs, j)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, j := range jobs {
		if err := deps.Publisher.Enqueue(ctx, queue.QOrchestrator, queue.TaskOrchestratorDebounce, OrchestratorJob{RecipientPhone: j.recipient, SenderPhone: j.sender}, &queue.EnqueueOpts{TaskID: fmt.Sprintf("recover:%s:%s:%d", j.recipient, j.sender, j.version), ProcessIn: OrchestratorDebounceDelay}); err != nil {
			return err
		}
	}
	return nil
}
