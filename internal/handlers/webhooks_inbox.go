package handlers

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/novoapex/novoapex-backend-api/internal/events"
	"github.com/novoapex/novoapex-backend-api/internal/idempotency"
	"github.com/novoapex/novoapex-backend-api/internal/queue"
)

// Acknowledge only after the exact queue envelope is committed to Postgres.
// Redis publication is an optional fast path; the worker dispatcher retries
// persisted rows indefinitely when Redis is unavailable.
func persistWebhookJob(ctx context.Context, pool *pgxpool.Pool, pub queue.Publisher, eventType, key string, payload any) error {
	if pool == nil {
		return errors.New("webhook inbox database unavailable")
	}
	var id string
	var inserted bool
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var err error
		if eventType == events.TypeWhatsAppWebhookReceived {
			if _, err := idempotency.Record(ctx, tx, key); err != nil {
				return err
			}
		}
		inserted, err = events.Insert(ctx, tx, events.Event{
			AggregateType: "webhook", AggregateID: key, Type: eventType, Payload: payload,
		})
		if err != nil || !inserted {
			return err
		}
		return tx.QueryRow(ctx, `SELECT id FROM domain_events WHERE aggregate_type='webhook' AND aggregate_id=$1 AND event_type=$2`, key, eventType).Scan(&id)
	})
	if err != nil {
		return err
	}
	if inserted && pub != nil {
		d := events.Dispatcher{Pool: pool, Publisher: pub, MaxAttempts: -1, Subscriptions: map[string][]events.Subscription{
			events.TypeWhatsAppWebhookReceived: {{Queue: queue.QWebhookProcessing, TaskType: queue.TaskWebhookProcess}},
			events.TypePaymentWebhookReceived:  {{Queue: queue.QPaymentEvents, TaskType: queue.TaskPaymentProcess}},
		}}
		// Persistence is already complete. Do not ask providers to redeliver
		// when only the opportunistic publish or its acknowledgement fails.
		_ = d.DispatchID(ctx, id)
	}
	return nil
}
