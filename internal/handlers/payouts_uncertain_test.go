package handlers

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/novoapex/novoapex-backend-api/internal/auth"
	"github.com/novoapex/novoapex-backend-api/internal/integrations/paystack"
)

type uncertainTransfer struct {
	accepted bool
	calls    int
}

func (m *uncertainTransfer) CreateTransferRecipient(context.Context, paystack.CreateRecipientRequest) (string, error) {
	return "RCP_audit", nil
}
func (m *uncertainTransfer) InitiateTransfer(context.Context, paystack.TransferRequest) (paystack.TransferResult, error) {
	m.calls++
	if m.accepted {
		return paystack.TransferResult{Status: "success", TransferCode: "TRF_audit"}, nil
	}
	return paystack.TransferResult{}, context.DeadlineExceeded
}
func TestPayoutAmbiguousProviderOutcomeKeepsFundsReserved(t *testing.T) {
	e := ep_startTest(t)
	for _, localWriteFailure := range []bool{false, true} {
		t.Run(fmt.Sprintf("local_write_failure_%t", localWriteFailure), func(t *testing.T) {
			biz := e.F.Business()
			now := time.Now().UTC()
			ep_seedPayment(t, e, "funds:"+biz.ID, biz.ID, "", "SUCCESS", "100.00", now, now)
			mover := &uncertainTransfer{accepted: localWriteFailure}
			if localWriteFailure {
				if _, err := e.Pool.Exec(t.Context(), `CREATE FUNCTION reject_payout_finalization() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected finalization failure'; END $$; CREATE TRIGGER reject_payout_finalization BEFORE UPDATE ON payouts FOR EACH ROW EXECUTE FUNCTION reject_payout_finalization()`); err != nil {
					t.Fatal(err)
				}
				defer func() {
					_, _ = e.Pool.Exec(context.Background(), `DROP TRIGGER reject_payout_finalization ON payouts; DROP FUNCTION reject_payout_finalization()`)
				}()
			}
			h := ep_mount(t, "/payouts", payoutsWriteTree(e, mover))
			claims := &auth.Claims{Phone: biz.OwnerPhone, BusinessID: biz.ID}
			if rec := s4o_requestPayout(t, h, "/payouts/request", fmt.Sprintf(s4o_payoutDTOBody, "40"), claims); rec.Code != http.StatusAccepted {
				t.Fatalf("ambiguous transfer: %d %s", rec.Code, rec.Body.String())
			}
			var status string
			if err := e.Pool.QueryRow(t.Context(), `SELECT status::text FROM payouts WHERE business_id=$1`, biz.ID).Scan(&status); err != nil || status != "PENDING" {
				t.Fatalf("status=%s err=%v", status, err)
			}
			if rec := s4o_requestPayout(t, h, "/payouts/request", fmt.Sprintf(s4o_payoutDTOBody, "100"), claims); rec.Code != http.StatusBadRequest {
				t.Fatalf("reservation spent twice: %d %s", rec.Code, rec.Body.String())
			}
			if mover.calls != 1 {
				t.Fatalf("provider called %d times", mover.calls)
			}
		})
	}
}
