package workers_test

// Safety regressions discovered during the October 2026 audit.

import (
	"context"
	"testing"
	"time"

	"github.com/novoapex/novoapex-backend-api/internal/orchestrator"
	"github.com/novoapex/novoapex-backend-api/internal/workers"
)

func TestAuditConversationTakeoverDuringLLMStopsAIReply(t *testing.T) {
	e := opipeStart(t)
	biz := e.factory.Business()
	sender := biz.OwnerPhone
	opipeInbound(t, e.db, biz.WhatsAppPhoneNumberID, sender, "audit-takeover-inbound", "hello")
	slow := &opipeSlowLLM{
		entered: make(chan struct{}),
		release: make(chan struct{}),
		inner: &opipeLLM{steps: []orchestrator.LlmResponse{opipeResp(func(r *orchestrator.LlmResponse) {
			r.ReplyText = "audit AI response after takeover"
		})}},
	}
	deps := e.deps
	deps.LLM = slow
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- workers.HandleDebouncedConversation(ctx, deps, workers.OrchestratorJob{
			RecipientPhone: biz.WhatsAppPhoneNumberID, SenderPhone: sender,
		})
	}()
	select {
	case <-slow.entered:
	case <-ctx.Done():
		t.Fatal("LLM was not reached")
	}
	if _, err := e.db.ExecContext(ctx, `UPDATE conversations SET is_escalated_to_human = true, state = 'ESCALATED'
		WHERE business_id = $1 AND customer_phone = $2`, biz.ID, sender); err != nil {
		close(slow.release)
		t.Fatal(err)
	}
	close(slow.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if n := opipeScalarInt(t, e.db, `SELECT count(*) FROM outbound_messages WHERE text_content = 'audit AI response after takeover'`); n != 0 {
		t.Fatalf("human takeover must suppress in-flight AI output; got %d AI outbound message(s) after takeover", n)
	}
}

func TestAuditConversationLeaseRejectsStaleOutputAndProcessesLatestOnce(t *testing.T) {
	e := opipeStart(t)
	biz := e.factory.Business()
	sender := biz.OwnerPhone
	opipeInbound(t, e.db, biz.WhatsAppPhoneNumberID, sender, "lease-first", "hello")
	slow := &opipeSlowLLM{entered: make(chan struct{}), release: make(chan struct{}), inner: &opipeLLM{steps: []orchestrator.LlmResponse{opipeResp(func(r *orchestrator.LlmResponse) { r.ReplyText = "obsolete response" })}}}
	deps := e.deps
	deps.LLM = slow
	job := workers.OrchestratorJob{RecipientPhone: biz.WhatsAppPhoneNumberID, SenderPhone: sender}
	done := make(chan error, 1)
	go func() { done <- workers.HandleDebouncedConversation(t.Context(), deps, job) }()
	select {
	case <-slow.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("model not reached")
	}
	opipeInbound(t, e.db, biz.WhatsAppPhoneNumberID, sender, "lease-newer", "one more question")
	latest := &opipeLLM{steps: []orchestrator.LlmResponse{opipeResp(func(r *orchestrator.LlmResponse) { r.ReplyText = "latest response" })}}
	second := e.deps
	second.LLM = latest
	if err := workers.HandleDebouncedConversation(t.Context(), second, job); err != nil {
		close(slow.release)
		t.Fatal(err)
	}
	if latest.callCount() != 0 {
		close(slow.release)
		t.Fatal("overlapping lease called model")
	}
	close(slow.release)
	if err := <-done; err == nil {
		t.Fatal("stale turn was committed")
	}
	if n := opipeScalarInt(t, e.db, `SELECT count(*) FROM outbound_messages WHERE text_content='obsolete response'`); n != 0 {
		t.Fatal("stale output survived")
	}
	if err := workers.HandleDebouncedConversation(t.Context(), second, job); err != nil {
		t.Fatal(err)
	}
	if err := workers.HandleDebouncedConversation(t.Context(), second, job); err != nil {
		t.Fatal(err)
	}
	if latest.callCount() != 1 {
		t.Fatalf("latest turn called model %d times", latest.callCount())
	}
	if n := opipeScalarInt(t, e.db, `SELECT count(*) FROM outbound_messages WHERE text_content='latest response'`); n != 1 {
		t.Fatalf("latest outputs=%d", n)
	}
}

func TestAuditQueuedAIReplyIsFencedAfterTakeoverAndRelease(t *testing.T) {
	e := opipeStart(t)
	biz := e.factory.Business()
	sender := biz.OwnerPhone
	e.llm.steps = []orchestrator.LlmResponse{opipeResp(nil)}
	opipeInbound(t, e.db, biz.WhatsAppPhoneNumberID, sender, "queued-before-takeover", "hello")
	opipeRun(t, e, biz, sender)
	id := opipeScalarStr(t, e.db, `SELECT id FROM outbound_messages WHERE business_id=$1 AND status='pending'`, biz.ID)
	// Same two generation bumps as the real takeover and release endpoints.
	if _, err := e.db.Exec(`UPDATE conversations SET processing_generation=processing_generation+2,state='LEAD',is_escalated_to_human=false WHERE business_id=$1`, biz.ID); err != nil {
		t.Fatal(err)
	}
	// A nil sender must never be reached for an invalidated queued generation.
	if err := workers.HandleOutboundSend(t.Context(), workers.OutboundDeps{Pool: e.pool}, id, true); err != nil {
		t.Fatal(err)
	}
	if got := opipeScalarStr(t, e.db, `SELECT status FROM outbound_messages WHERE id=$1`, id); got != "failed_human_takeover" {
		t.Fatalf("queued AI status=%s", got)
	}
}
