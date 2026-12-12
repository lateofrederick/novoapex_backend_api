// Package workers ports the Stage 7 business-logic processors and crons
// (libs/queue/src/processors): payment-event.processor.ts,
// follow-up.processor.ts, follow-up-scanner.processor.ts,
// outbox-sweep.processor.ts, retention-scanner.processor.ts.
//
// Money boundary: paystack.NormalisedPaymentEvent carries provider MINOR
// units; money.FromMinorUnits is the single minor->major conversion point.
// Everything downstream (payments.amount, order totals, message copy) stays
// shopspring decimal major units end-to-end.
package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"github.com/novoapex/novoapex-backend-api/internal/domain"
	"github.com/novoapex/novoapex-backend-api/internal/events"
	"github.com/novoapex/novoapex-backend-api/internal/integrations/paystack"
	"github.com/novoapex/novoapex-backend-api/internal/money"
	"github.com/novoapex/novoapex-backend-api/internal/queue"
)

// waClient is the narrow WhatsApp seam; *whatsapp.Client satisfies it today.
type waClient interface {
	SendTextMessage(ctx context.Context, phoneNumberID, to, text string) error
}

// Deps carries the worker subtree collaborators. A nil Publisher logs instead
// of enqueuing (ADR 0001 bridge gap); durable rows are never lost on it.
type Deps struct {
	Pool      *pgxpool.Pool
	Publisher queue.Publisher
	WA        waClient

	ReengagementThresholdMultiplier float64
	ReengagementCooldownDays        int
	NewArrivalsIntervalDays         int
}

// PaymentEventJob mirrors PaymentEventJobData (schemas/payment-event.schema.ts).
type PaymentEventJob struct {
	ProviderName string          `json:"providerName"`
	RawPayload   json.RawMessage `json:"rawPayload"`
	ReceivedAt   string          `json:"receivedAt"`
}

// outboundSendJob is the TaskOutboundSend body:
// outboundQueue.add('send-message', {outboundMessageId}).
type outboundSendJob struct {
	OutboundMessageID string `json:"outboundMessageId"`
}

// RegisterPaymentEvents wires the payment-events handler onto reg.
func RegisterPaymentEvents(reg queue.Registrar, deps Deps) {
	reg.Register(queue.TaskPaymentProcess, func(ctx context.Context, payload []byte) error {
		var job PaymentEventJob
		if err := json.Unmarshal(payload, &job); err != nil {
			return fmt.Errorf("payment-events: decode job: %w", err)
		}
		evt, err := paystack.ParseWebhookEvent(job.RawPayload)
		if err != nil {
			return fmt.Errorf("payment-events: parse webhook (%s): %w", job.ProviderName, err)
		}
		return HandlePaymentEvent(ctx, deps, evt)
	})
}

// HandlePaymentEvent applies one provider outcome under a transaction. Event
// delivery deduplication is separate from the transaction's monotonic state:
// PENDING/FAILED may advance to SUCCESS, but SUCCESS cannot be downgraded.
func HandlePaymentEvent(ctx context.Context, deps Deps, evt paystack.NormalisedPaymentEvent) error {
	if deps.Pool == nil {
		return errors.New("payment-events: nil pool")
	}
	if strings.HasPrefix(evt.Event, "transfer.") {
		return handleTransferEvent(ctx, deps.Pool, evt)
	}
	switch evt.Event {
	case "charge.success":
		evt.Status = "success"
	case "charge.failed":
		evt.Status = "failed"
	case "charge.pending":
		evt.Status = "pending"
	default:
		slog.WarnContext(ctx, "Ignoring unsupported payment event", "eventType", evt.Event)
		return nil
	}
	if evt.Reference == "" || evt.AmountMinor <= 0 || evt.Currency == "" {
		return errors.New("payment-events: reference, positive amount and currency are required")
	}
	evt.Currency = strings.ToUpper(evt.Currency)
	amount := money.FromMinorUnits(evt.AmountMinor)
	now := time.Now().UTC()
	var outboundID, paidOrderID, businessID string
	err := pgx.BeginFunc(ctx, deps.Pool, func(tx pgx.Tx) error {
		// Serialize duplicate/reordered outcomes even before a payment row exists.
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, "payment:"+evt.Reference); err != nil {
			return err
		}
		var paymentID, priorStatus, priorProvider, priorCurrency, priorBusiness string
		var priorAmount decimal.Decimal
		err := tx.QueryRow(ctx, `SELECT id, status::text, provider, amount, currency, business_id FROM payments WHERE external_reference=$1 FOR UPDATE`, evt.Reference).
			Scan(&paymentID, &priorStatus, &priorProvider, &priorAmount, &priorCurrency, &priorBusiness)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if err == nil {
			if priorProvider != evt.Provider || !priorAmount.Equal(amount) || priorCurrency != evt.Currency || (evt.BusinessID != "" && priorBusiness != evt.BusinessID) {
				return errors.New("payment-events: conflicting identity for existing payment reference")
			}
			if priorStatus == "SUCCESS" || priorStatus == paymentStatusFor(evt.Status) || (priorStatus == "FAILED" && evt.Status == "pending") {
				return nil
			}
		}
		match, err := resolvePaymentOrder(ctx, tx, evt, amount)
		if err != nil {
			return err
		}
		if match.businessID == "" {
			return nil
		}
		businessID = match.businessID
		manual, reason := match.manual, match.reason
		settled := false
		if match.orderID != "" && !manual {
			switch evt.Status {
			case "success":
				if (match.orderStatus == "CONFIRMED" || match.orderStatus == "PAYMENT_PENDING") && !match.stockRestored {
					if _, err := tx.Exec(ctx, `UPDATE orders SET status='PAID',updated_at=$2 WHERE id=$1`, match.orderID, now); err != nil {
						return err
					}
					if err := transitionOrderConversationTx(ctx, tx, match.orderID, domain.StateInvoicing, domain.StatePaid); err != nil {
						return err
					}
					settled = true
					paidOrderID = match.orderID
				} else {
					// Never silently fulfill a payment after cancellation/restock or apply
					// a second receipt to an already-paid order. Hold it for reconciliation.
					manual = true
					reason = "order_not_payable"
				}
			case "failed":
				if err := cancelOrderTx(ctx, tx, match.orderID, "payment_failed", now); err != nil {
					return err
				}
			}
		}
		if evt.Status == "success" && match.orderID == "" {
			manual = true
			if reason == "" {
				reason = "unmatched_payment"
			}
		}
		if paymentID == "" {
			paymentID = uuid.NewString()
		}
		var paidAt any
		if evt.Status == "success" {
			if evt.PaidAt.IsZero() {
				paidAt = now
			} else {
				paidAt = evt.PaidAt.UTC()
			}
		}
		var reconciledAt any
		if settled {
			reconciledAt = now
		}
		raw := evt.RawJSON
		if !json.Valid(raw) {
			raw = []byte(`{}`)
		}
		_, err = tx.Exec(ctx, `INSERT INTO payments
   (id,business_id,customer_id,order_id,external_reference,amount,currency,provider,network,status,paid_at,reconciled_at,raw_webhook_payload,reconciliation_required,reconciliation_reason)
   VALUES($1,$2,NULLIF($3,''),NULLIF($4,''),$5,$6,$7,$8,NULLIF($9,''),$10,$11,$12,$13,$14,NULLIF($15,''))
   ON CONFLICT(external_reference) DO UPDATE SET status=EXCLUDED.status,paid_at=EXCLUDED.paid_at,
   reconciled_at=EXCLUDED.reconciled_at,raw_webhook_payload=EXCLUDED.raw_webhook_payload,
   order_id=EXCLUDED.order_id,customer_id=EXCLUDED.customer_id,network=EXCLUDED.network,
   reconciliation_required=EXCLUDED.reconciliation_required,reconciliation_reason=EXCLUDED.reconciliation_reason`,
			paymentID, match.businessID, match.customerID, match.orderID, evt.Reference, amount, evt.Currency, evt.Provider, evt.AuthorizationBank, paymentStatusFor(evt.Status), paidAt, reconciledAt, raw, manual, reason)
		if err != nil {
			return fmt.Errorf("payment-events: persist payment: %w", err)
		}
		if settled {
			if _, err := tx.Exec(ctx, `UPDATE scheduled_follow_ups SET cancelled_at=$2 WHERE order_id=$1 AND executed_at IS NULL AND cancelled_at IS NULL`, match.orderID, now); err != nil {
				return err
			}
			outboundID, err = persistPaymentConfirmation(ctx, tx, paymentID, confirmationInput{businessID: match.businessID, customerID: match.customerID, currency: evt.Currency, amountMajor: amount})
			if err != nil {
				return err
			}
		}
		if evt.Status == "success" && evt.AuthorizationBank != "" && match.customerID != "" {
			if _, err := tx.Exec(ctx, `UPDATE customer_profiles SET preferred_payment_network=$2,updated_at=$3 WHERE customer_id=$1`, match.customerID, evt.AuthorizationBank, now); err != nil {
				return err
			}
		}
		if manual {
			slog.WarnContext(ctx, "Payment held for manual reconciliation", "paymentId", paymentID, "reason", reason)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if outboundID != "" && deps.Publisher != nil {
		if err := queue.PublishOutbound(ctx, deps.Publisher, outboundID); err != nil {
			slog.WarnContext(ctx, "Payment confirmation retained for outbox sweep", "outboundMessageId", outboundID, "error", err)
		}
	}
	if paidOrderID != "" {
		_ = EnqueuePush(ctx, deps.Publisher, PushJobPayload{BusinessID: businessID, Title: "Payment Confirmed! 💰", Body: fmt.Sprintf("%s %s paid for order. Ready to fulfill.", evt.Currency, amount.StringFixed(2)), Sound: "default", ChannelID: "orders", Priority: "high", Data: map[string]any{"type": "ORDER_PAID", "version": "1.0", "entityId": paidOrderID, "url": "/orders/" + paidOrderID, "metadata": map[string]any{"orderId": paidOrderID, "amountPaid": amount.StringFixed(2), "currency": evt.Currency, "paymentReference": evt.Reference}}})
	}
	return nil
}

type paymentOrderMatch struct {
	businessID, customerID, orderID, orderStatus string
	stockRestored, manual                        bool
	reason                                       string
}

func resolvePaymentOrder(ctx context.Context, tx pgx.Tx, evt paystack.NormalisedPaymentEvent, amount decimal.Decimal) (paymentOrderMatch, error) {
	var m paymentOrderMatch
	var total decimal.Decimal
	var currency string
	err := tx.QueryRow(ctx, `SELECT business_id,customer_id,id,status::text,total_amount,currency,stock_restored_at IS NOT NULL FROM orders WHERE id=$1 FOR UPDATE`, evt.Reference).
		Scan(&m.businessID, &m.customerID, &m.orderID, &m.orderStatus, &total, &currency, &m.stockRestored)
	if err == nil {
		if evt.BusinessID != "" && evt.BusinessID != m.businessID {
			return paymentOrderMatch{}, errors.New("payment-events: order tenant metadata mismatch")
		}
		if currency != evt.Currency || !total.Equal(amount) {
			m.manual = true
			m.reason = "amount_or_currency_mismatch"
		}
		return m, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return m, err
	}
	// Legacy transactions may not carry an order reference. Only an unambiguous
	// same-currency phone/amount match may settle, and it is locked/revalidated.
	phone := customerPhoneFromRaw(evt.RawJSON)
	if phone == "" {
		return m, nil
	}
	rows, err := tx.Query(ctx, `SELECT c.id,c.business_id,o.id FROM customers c
 LEFT JOIN orders o ON o.customer_id=c.id AND o.status IN ('CONFIRMED','PAYMENT_PENDING') AND o.total_amount=$2 AND o.currency=$3
 WHERE c.phone=$1 AND ($4='' OR c.business_id=$4)`, phone, amount, evt.Currency, evt.BusinessID)
	if err != nil {
		return m, err
	}
	customers := map[string]string{}
	var candidates []paymentOrderMatch
	for rows.Next() {
		var cid, biz string
		var oid pgtype.Text
		if err := rows.Scan(&cid, &biz, &oid); err != nil {
			rows.Close()
			return m, err
		}
		customers[cid] = biz
		if oid.Valid {
			candidates = append(candidates, paymentOrderMatch{businessID: biz, customerID: cid, orderID: oid.String})
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return m, err
	}
	if len(candidates) > 1 {
		return m, nil
	}
	if len(candidates) == 1 {
		m = candidates[0]
		err := tx.QueryRow(ctx, `SELECT status::text,stock_restored_at IS NOT NULL FROM orders WHERE id=$1 FOR UPDATE`, m.orderID).Scan(&m.orderStatus, &m.stockRestored)
		return m, err
	}
	if len(customers) == 1 {
		for cid, biz := range customers {
			m.customerID = cid
			m.businessID = biz
		}
		m.manual = true
		m.reason = "unmatched_payment"
	}
	return m, nil
}

func paymentStatusFor(normalisedStatus string) string {
	switch normalisedStatus {
	case "success":
		return "SUCCESS"
	case "failed":
		return "FAILED"
	default:
		return "PENDING"
	}
}

// cancelOrder marks the order CANCELLED (unless already paid), closes the
// conversation INVOICING -> CANCELLED and emits order.cancelled — all in one
// transaction so the event can never exist without its state change. Shared by
// the failed-payment path and the checkout-expiry scanner.
func cancelOrder(ctx context.Context, pool *pgxpool.Pool, orderID, reason string, now time.Time) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error { return cancelOrderTx(ctx, tx, orderID, reason, now) })
}

func cancelOrderTx(ctx context.Context, tx pgx.Tx, orderID, reason string, now time.Time) error {
	tag, err := tx.Exec(ctx, `UPDATE orders SET status='CANCELLED',updated_at=$2 WHERE id=$1 AND status IN ('CONFIRMED','PAYMENT_PENDING')`, orderID, now)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return nil
	}
	if err := transitionOrderConversationTx(ctx, tx, orderID, domain.StateInvoicing, domain.StateCancelled); err != nil {
		return err
	}
	_, err = events.Insert(ctx, tx, events.Event{AggregateType: events.AggregateTypeOrder, AggregateID: orderID, Type: events.TypeOrderCancelled, Payload: events.OrderCancelled{OrderID: orderID, Reason: reason}})
	return err
}

func transitionOrderConversationTx(ctx context.Context, tx pgx.Tx, orderID string, from, to domain.ConversationState) error {
	var convID string
	if err := tx.QueryRow(ctx, `SELECT COALESCE(conversation_id,'') FROM orders WHERE id=$1`, orderID).Scan(&convID); err != nil {
		return err
	}
	if convID == "" {
		return nil
	}
	_, err := domain.TransitionTx(ctx, tx, convID, from, to)
	return err
}

type confirmationInput struct {
	businessID  string
	customerID  string
	currency    string
	amountMajor decimal.Decimal
}

func persistPaymentConfirmation(ctx context.Context, tx pgx.Tx, paymentID string, in confirmationInput) (string, error) {
	var phone string
	err := tx.QueryRow(ctx,
		`SELECT phone FROM customers WHERE id = $1`, in.customerID).Scan(&phone)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("payment-events: confirmation customer lookup: %w", err)
	}

	var conversationID string
	err = tx.QueryRow(ctx,
		`SELECT id FROM conversations WHERE business_id = $1 AND customer_phone = $2`,
		in.businessID, phone).Scan(&conversationID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("payment-events: confirmation conversation lookup: %w", err)
	}

	formattedAmount := in.currency + " " + in.amountMajor.StringFixed(2)
	text := fmt.Sprintf(
		"✅ Payment of *%s* received for your order. Thank you! 🎉\n\nYour order is now being processed.",
		formattedAmount)

	rawPayload := []byte(fmt.Sprintf(
		`{"messaging_product":"whatsapp","to":%q,"type":"text","text":{"body":%q}}`,
		phone, text))

	outboundID := uuid.NewString()
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbound_messages
			(id, business_id, conversation_id, recipient_phone, message_type,
			 text_content, raw_payload, status, delivery_key)
		VALUES ($1, $2, $3, $4, 'text', $5, $6, 'pending', $7) ON CONFLICT (delivery_key) WHERE delivery_key IS NOT NULL DO NOTHING`,
		outboundID, in.businessID, conversationID, phone, text, rawPayload, "payment-confirmation:"+paymentID); err != nil {
		return "", fmt.Errorf("payment-events: persist confirmation outbound: %w", err)
	}

	if err := tx.QueryRow(ctx, `SELECT id FROM outbound_messages WHERE delivery_key=$1`, "payment-confirmation:"+paymentID).Scan(&outboundID); err != nil {
		return "", err
	}
	return outboundID, nil
}

// customerPhoneFromRaw reads data.customer.phone from the verbatim webhook
// body. Delta note vs Node: NormalisedPaymentEvent there carries
// customerPhone; the Go contract does not (yet), so Strategy B extracts it
// here until the contract gains the field.
func customerPhoneFromRaw(raw []byte) string {
	var body struct {
		Data struct {
			Customer struct {
				Phone string `json:"phone"`
			} `json:"customer"`
		} `json:"data"`
	}
	if err := json.Unmarshal(raw, &body); err != nil {
		return ""
	}
	return body.Data.Customer.Phone
}
