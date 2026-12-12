package handlers

import (
	"errors"
	"github.com/go-chi/chi/v5"
	"net/http"
	"testing"

	"github.com/novoapex/novoapex-backend-api/internal/events"
	"github.com/novoapex/novoapex-backend-api/internal/queue"
)

func TestWebhookInboxSurvivesRedisOutageAndSeparatesPaymentOutcomes(t *testing.T) {
	e := ep_startTest(t)
	failed := &s5_fakePublisher{err: errors.New("Redis unavailable")}
	h := s5_mountPayments(t, e, failed)
	for _, status := range []string{"pending", "success", "success"} {
		body := []byte(`{"event":"charge.` + status + `","data":{"reference":"same-order","amount":5100,"currency":"GHS"}}`)
		if rec := s5_postPayments(t, h, "paystack", body, s5_paystackSign(s5_paystackSecret, body), ""); rec.Code != http.StatusOK {
			t.Fatalf("durable intake: %d %s", rec.Code, rec.Body.String())
		}
	}
	var count int
	if err := e.Pool.QueryRow(t.Context(), `SELECT count(*) FROM domain_events WHERE status='PENDING' AND event_type=$1`, events.TypePaymentWebhookReceived).Scan(&count); err != nil || count != 2 {
		t.Fatalf("durable outcomes=%d err=%v", count, err)
	}
	if _, err := e.Pool.Exec(t.Context(), `UPDATE domain_events SET next_attempt_at=CURRENT_TIMESTAMP`); err != nil {
		t.Fatal(err)
	}
	recovered := &s5_fakePublisher{}
	d := events.Dispatcher{Pool: e.Pool, Publisher: recovered, MaxAttempts: -1, Subscriptions: map[string][]events.Subscription{
		events.TypePaymentWebhookReceived: {{Queue: queue.QPaymentEvents, TaskType: queue.TaskPaymentProcess}},
	}}
	if n, err := d.Drain(t.Context()); err != nil || n != 2 {
		t.Fatalf("recovery drain=%d err=%v", n, err)
	}
	if recovered.len() != 2 {
		t.Fatalf("recovered jobs=%d", recovered.len())
	}
}

func TestWebhookInboxPersistenceFailureRequestsProviderRetry(t *testing.T) {
	body := s5_chargeSuccessBody()
	r := chi.NewRouter()
	MountPaymentsIngest(r, PaymentsIngestDeps{PaystackSecret: s5_paystackSecret})
	rec := s5_postPayments(t, r, "paystack", body, s5_paystackSign(s5_paystackSecret, body), "")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("got %d, want retryable 503", rec.Code)
	}
}
