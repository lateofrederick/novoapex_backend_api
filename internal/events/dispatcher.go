// Package events
// The transactional-outbox dispatcher: publishes PENDING domain_events to
// their queue subscribers. Producers emit events inside their own transaction
// and signal via LISTEN/NOTIFY on commit (see events.Insert); this dispatcher
// wakes on the channel and drains, with a poll backstop so a missed
// notification can never strand an event.
package events

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/novoapex/novoapex-backend-api/internal/observability/metrics"
	"github.com/novoapex/novoapex-backend-api/internal/queue"
)

// Subscription routes one event type to a target queue + task type.
type Subscription struct {
	Queue    string
	TaskType string
}

// DeadLetterHook reports an event whose publish attempts are exhausted. It is
// nil-safe and wired by the worker main to Sentry (mirrors queue.SentryHook);
// tests may swap it out.
var DeadLetterHook func(eventType, aggregateID string, err error)

// Dispatcher publishes PENDING events. Consumers are at-least-once and must
// dedupe on their own natural keys, so re-delivery after a crash is safe.
type Dispatcher struct {
	Pool          *pgxpool.Pool
	Publisher     queue.Publisher
	Subscriptions map[string][]Subscription
	MaxAttempts   int // publish attempts before an event goes DEAD (0 = default)
	PollInterval  time.Duration
	BatchSize     int
}

const (
	defaultPollInterval = 5 * time.Second
	defaultMaxAttempts  = 5
	defaultBatchSize    = 100
)

func (d *Dispatcher) pollInterval() time.Duration {
	if d.PollInterval > 0 {
		return d.PollInterval
	}
	return defaultPollInterval
}

func (d *Dispatcher) maxAttempts() int {
	if d.MaxAttempts > 0 {
		return d.MaxAttempts
	}
	return defaultMaxAttempts
}

func (d *Dispatcher) batchSize() int {
	if d.BatchSize > 0 {
		return d.BatchSize
	}
	return defaultBatchSize
}

// Run blocks, LISTENing on the event channel and draining on every
// notification (plus a poll backstop) until ctx is cancelled.
func (d *Dispatcher) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		// A dedicated listener must not reserve a worker pool slot indefinitely.
		conn, err := pgx.ConnectConfig(ctx, d.Pool.Config().ConnConfig.Copy())
		if err == nil {
			_, err = conn.Exec(ctx, "LISTEN "+ChannelName)
		}
		if err == nil {
			for ctx.Err() == nil {
				for {
					n, drainErr := d.Drain(ctx)
					if drainErr != nil {
						slog.Error("events: drain failed", "err", drainErr)
						break
					}
					if n < d.batchSize() {
						break
					}
				}
				waitCtx, cancel := context.WithTimeout(ctx, d.pollInterval())
				_, waitErr := conn.WaitForNotification(waitCtx)
				cancel()
				if waitErr != nil && !errors.Is(waitErr, context.DeadlineExceeded) {
					err = waitErr
					break
				}
			}
		}
		if conn != nil {
			_ = conn.Close(context.WithoutCancel(ctx))
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		slog.Error("events: listener reconnecting", "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d.pollInterval()):
		}
	}
	return ctx.Err()
}

// Drain claims rows with short statements, publishes outside a transaction,
// then acknowledges with the lease token. Concurrent replicas can drain safely.
func (d *Dispatcher) Drain(ctx context.Context) (int, error) {
	var count int64
	var age float64
	if err := d.Pool.QueryRow(ctx, `SELECT count(*),COALESCE(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP-min(occurred_at)),0)::float8 FROM domain_events WHERE status='PENDING'`).Scan(&count, &age); err == nil {
		metrics.PendingEvents.Set(float64(count))
		metrics.OldestEventAge.Set(age)
	}
	published := 0
	for i := 0; i < d.batchSize(); i++ {
		ok, found, err := d.dispatch(ctx, "")
		if err != nil {
			return published, err
		}
		if !found {
			break
		}
		if ok {
			published++
		}
	}
	return published, nil
}

// DispatchID opportunistically delivers a durably stored webhook. A worker
// replica may already hold its lease; in that case the HTTP request need not wait.
func (d *Dispatcher) DispatchID(ctx context.Context, id string) error {
	_, _, err := d.dispatch(ctx, id)
	return err
}

func (d *Dispatcher) dispatch(ctx context.Context, id string) (bool, bool, error) {
	token := uuid.NewString()
	var eventID, aggregateID, eventType, payload string
	var attempts int
	err := d.Pool.QueryRow(ctx, `
 WITH candidate AS (
  SELECT id FROM domain_events
  WHERE status = 'PENDING' AND next_attempt_at <= CURRENT_TIMESTAMP
    AND (dispatch_expires_at IS NULL OR dispatch_expires_at < CURRENT_TIMESTAMP)
    AND ($1 = '' OR id = $1)
  ORDER BY occurred_at, id LIMIT 1 FOR UPDATE SKIP LOCKED
 )
 UPDATE domain_events e SET dispatch_token = $2,
   dispatch_expires_at = CURRENT_TIMESTAMP + interval '30 seconds'
 FROM candidate c WHERE e.id = c.id
 RETURNING e.id, e.aggregate_id, e.event_type, COALESCE(convert_from(e.payload_bytes, 'UTF8'), e.payload::text), e.attempts`, id, token).
		Scan(&eventID, &aggregateID, &eventType, &payload, &attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, false, nil
	}
	if err != nil {
		return false, false, fmt.Errorf("events: claim: %w", err)
	}
	publishCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	publishErr := d.publish(publishCtx, eventType, payload, aggregateID)
	cancel()
	if publishErr != nil {
		attempts++
		status := "PENDING"
		if d.MaxAttempts >= 0 && attempts >= d.maxAttempts() {
			status = "DEAD"
		}
		_, err = d.Pool.Exec(ctx, `UPDATE domain_events SET attempts=$3, last_error=$4,
    status=$5, dispatch_token=NULL, dispatch_expires_at=NULL,
    next_attempt_at=CURRENT_TIMESTAMP + interval '5 seconds'
    WHERE id=$1 AND dispatch_token=$2`, eventID, token, attempts, publishErr.Error(), status)
		if err != nil {
			return false, true, fmt.Errorf("events: release failed claim: %w", err)
		}
		if status == "DEAD" && DeadLetterHook != nil {
			DeadLetterHook(eventType, aggregateID, publishErr)
		}
		slog.Error("events: publish failed", "eventType", eventType, "attempts", attempts, "status", status, "err", publishErr)
		return false, true, nil
	}
	tag, err := d.Pool.Exec(ctx, `UPDATE domain_events SET status='PUBLISHED',
   published_at=CURRENT_TIMESTAMP, dispatch_token=NULL, dispatch_expires_at=NULL,
   last_error=NULL WHERE id=$1 AND dispatch_token=$2`, eventID, token)
	if err != nil {
		return false, true, fmt.Errorf("events: acknowledge: %w", err)
	}
	return tag.RowsAffected() == 1, true, nil
}

// publish fans one event out to every subscriber. An event with no subscribers
// is treated as handled (marked PUBLISHED), never retried.
func (d *Dispatcher) publish(ctx context.Context, eventType, payload, aggregateID string) error {
	subs := d.Subscriptions[eventType]
	if len(subs) == 0 {
		return nil
	}
	if d.Publisher == nil {
		return errors.New("events: dispatcher has no publisher")
	}
	v := json.RawMessage(payload)
	if !json.Valid(v) {
		return fmt.Errorf("events: invalid %s payload", eventType)
	}
	for _, sub := range subs {
		var opts *queue.EnqueueOpts
		switch eventType {
		case TypeWhatsAppWebhookReceived:
			opts = &queue.EnqueueOpts{TaskID: aggregateID, MaxRetry: 2}
		case TypePaymentWebhookReceived:
			opts = &queue.EnqueueOpts{TaskID: aggregateID, MaxRetry: 4}
		}
		if err := d.Publisher.Enqueue(ctx, sub.Queue, sub.TaskType, v, opts); err != nil {
			return fmt.Errorf("events: enqueue %s to %s: %w", eventType, sub.TaskType, err)
		}
	}
	return nil
}
