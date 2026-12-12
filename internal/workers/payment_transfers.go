package workers

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"github.com/novoapex/novoapex-backend-api/internal/integrations/paystack"
	"github.com/novoapex/novoapex-backend-api/internal/money"
)

// Transfer notifications finalize reserved vendor payouts. They never create
// customer receipts or settle customer orders, even when a reference collides.
func handleTransferEvent(ctx context.Context, pool *pgxpool.Pool, evt paystack.NormalisedPaymentEvent) error {
	switch evt.Event {
	case "transfer.success", "transfer.failed", "transfer.reversed":
	default:
		return nil
	}
	if evt.Reference == "" {
		return errors.New("transfer event: missing reference")
	}
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		var id, biz, currency, status string
		var amount decimal.Decimal
		var reversed pgtype.Timestamp
		err := tx.QueryRow(ctx, `SELECT id,business_id,currency,amount,status::text,transfer_reversed_at FROM payouts WHERE reference=$1 FOR UPDATE`, evt.Reference).Scan(&id, &biz, &currency, &amount, &status, &reversed)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if evt.AmountMinor <= 0 || !amount.Equal(money.FromMinorUnits(evt.AmountMinor)) || currency != strings.ToUpper(evt.Currency) || (evt.BusinessID != "" && evt.BusinessID != biz) {
			return fmt.Errorf("transfer event: payout identity mismatch for %s", evt.Reference)
		}
		next := status
		switch evt.Event {
		case "transfer.success":
			if reversed.Valid {
				return nil
			}
			next = "SUCCESS"
		case "transfer.failed":
			if status == "SUCCESS" || reversed.Valid {
				return nil
			}
			next = "FAILED"
		case "transfer.reversed":
			next = "FAILED"
		}
		_, err = tx.Exec(ctx, `UPDATE payouts SET status=$2,paystack_transfer_id=COALESCE(NULLIF($3,''),paystack_transfer_id),updated_at=CURRENT_TIMESTAMP,
   transfer_reversed_at=CASE WHEN $4 THEN COALESCE(transfer_reversed_at,CURRENT_TIMESTAMP) ELSE transfer_reversed_at END WHERE id=$1`, id, next, evt.TransferCode, evt.Event == "transfer.reversed")
		return err
	})
}
