// Payment initiation: the order.created consumer that generates and delivers
// the checkout link, split out of the old CRM materialiser. Idempotent on the
// order's payment_url (first write wins), so an at-least-once redelivery never
// produces a second Paystack transaction.
package workers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"github.com/novoapex/novoapex-backend-api/internal/events"
	"github.com/novoapex/novoapex-backend-api/internal/queue"
)

// PaystackInitiator mirrors PaymentProvider.initiatePayment
// (libs/common/src/payments/payment-provider.interface.ts:122) — the single
// capability payment initiation needs from the payment factory.
type PaystackInitiator interface {
	InitiatePayment(ctx context.Context, req PaymentRequest) (PaymentLink, error)
}

// PaymentRequest mirrors InitiatePaymentParams. Amount stays in MAJOR units
// here; conversion to provider minor units belongs to the Paystack adapter.
type PaymentRequest struct {
	Amount        decimal.Decimal
	Currency      string
	CustomerPhone string
	Reference     string
	CallbackURL   string
	BusinessID    string
}

// PaymentLink mirrors InitiatePaymentResult.
type PaymentLink struct {
	ProviderReference string
	PaymentURL        string
	Status            string // "initiated" | "failed"
}

// PaymentInitDeps carries the payment-init collaborators.
type PaymentInitDeps struct {
	Pool      *pgxpool.Pool
	Publisher queue.Publisher
	Paystack  PaystackInitiator
}

// RegisterPaymentInit attaches the payment-init handler to the worker registrar.
func RegisterPaymentInit(reg queue.Registrar, deps PaymentInitDeps) {
	reg.Register(queue.TaskPaymentInit, func(ctx context.Context, payload []byte) error {
		var evt events.OrderCreated
		if err := json.Unmarshal(payload, &evt); err != nil {
			return fmt.Errorf("payment-init: decode order.created: %w", err)
		}
		return HandlePaymentInit(ctx, deps, evt)
	})
}

// HandlePaymentInit generates a link using the order's authoritative identity
// and commits the link and uniquely keyed invoice in the same transaction.
// Replays also repair old rows whose payment_url predates invoice persistence.
func HandlePaymentInit(ctx context.Context, deps PaymentInitDeps, evt events.OrderCreated) error {
	var existing, status string
	var total decimal.Decimal
	err := deps.Pool.QueryRow(ctx, `SELECT business_id,customer_id,COALESCE(conversation_id,''),currency,total_amount,COALESCE(payment_url,''),status::text FROM orders WHERE id=$1`, evt.OrderID).
		Scan(&evt.BusinessID, &evt.CustomerID, &evt.ConversationID, &evt.Currency, &total, &existing, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if status != "CONFIRMED" && status != "PAYMENT_PENDING" {
		return nil
	}
	var phone, callbackURL, waPhoneNumberID string
	err = deps.Pool.QueryRow(ctx, `SELECT c.phone,COALESCE(b.payment_callback_url,''),b.whatsapp_phone_number_id FROM customers c JOIN businesses b ON b.id=c.business_id WHERE c.id=$1 AND c.business_id=$2`, evt.CustomerID, evt.BusinessID).Scan(&phone, &callbackURL, &waPhoneNumberID)
	if err != nil {
		return err
	}
	if callbackURL == "" {
		callbackURL = "https://novoapex.com/success"
	}
	link := existing
	if link == "" {
		result, err := deps.Paystack.InitiatePayment(ctx, PaymentRequest{Amount: total, Currency: evt.Currency, CustomerPhone: phone, Reference: evt.OrderID, CallbackURL: callbackURL, BusinessID: evt.BusinessID})
		if err != nil {
			return err
		}
		if result.Status != "initiated" || result.PaymentURL == "" {
			return errors.New("payment-init: no payment link returned")
		}
		link = result.PaymentURL
	}
	var outboundID string
	err = pgx.BeginFunc(ctx, deps.Pool, func(tx pgx.Tx) error {
		var currentURL, currentStatus string
		if err := tx.QueryRow(ctx, `SELECT COALESCE(payment_url,''),status::text FROM orders WHERE id=$1 FOR UPDATE`, evt.OrderID).Scan(&currentURL, &currentStatus); err != nil {
			return err
		}
		if currentStatus != "CONFIRMED" && currentStatus != "PAYMENT_PENDING" {
			return nil
		}
		if currentURL != "" {
			link = currentURL
		}
		if _, err := tx.Exec(ctx, `UPDATE orders SET payment_url=$2,updated_at=CURRENT_TIMESTAMP WHERE id=$1`, evt.OrderID, link); err != nil {
			return err
		}
		if phone == "" || waPhoneNumberID == "" {
			return errors.New("payment-init: customer/WhatsApp delivery identity missing")
		}
		var err error
		outboundID, err = persistPaymentInvoice(ctx, tx, evt, phone, total, link)
		return err
	})
	if err != nil {
		return err
	}
	if outboundID != "" && deps.Publisher != nil {
		if err := queue.PublishOutbound(ctx, deps.Publisher, outboundID); err != nil {
			// The persisted invoice is the retry source; its publication is also
			// recovered by SweepOutbox if Redis is unavailable after the commit.
			slog.WarnContext(ctx, "Invoice retained for outbound recovery", "orderId", evt.OrderID, "error", err)
		}
	}
	return nil
}

func persistPaymentInvoice(ctx context.Context, tx pgx.Tx, evt events.OrderCreated, phone string, total decimal.Decimal, paymentURL string) (string, error) {
	methods := GetCurrencyConfig(evt.Currency).PaymentMethods
	paymentText := fmt.Sprintf(
		"Thank you for confirming your order!\n\nYour total is *%s %s*.\n\nTap the link below to pay securely with %s:\n%s",
		evt.Currency, total.StringFixed(2), methods, paymentURL)

	rawPayload, err := json.Marshal(map[string]any{
		"messaging_product": "whatsapp",
		"to":                phone,
		"type":              "text",
		"text":              map[string]string{"body": paymentText},
	})
	if err != nil {
		return "", err
	}

	outboundID := crmNewID()
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbound_messages
			(id, recipient_phone, message_type, text_content, raw_payload, status,
			 business_id, conversation_id, delivery_key)
		VALUES ($1, $2, 'text', $3, $4, 'pending', $5, NULLIF($6, ''), $7) ON CONFLICT(delivery_key) WHERE delivery_key IS NOT NULL DO NOTHING`,
		outboundID, phone, paymentText, rawPayload, evt.BusinessID, evt.ConversationID, "invoice:"+evt.OrderID); err != nil {
		return "", fmt.Errorf("payment-init: persist invoice outbound: %w", err)
	}

	if err := tx.QueryRow(ctx, `SELECT id FROM outbound_messages WHERE delivery_key=$1`, "invoice:"+evt.OrderID).Scan(&outboundID); err != nil {
		return "", err
	}
	return outboundID, nil
}
