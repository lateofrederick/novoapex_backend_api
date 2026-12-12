package workers_test

import (
	"testing"

	"github.com/novoapex/novoapex-backend-api/internal/harness"
	"github.com/novoapex/novoapex-backend-api/internal/integrations/paystack"
	"github.com/novoapex/novoapex-backend-api/internal/workers"
)

// These safety regressions run normally: receipts may advance their ledger
// status, but only validated, payable orders may enter fulfillment.
func TestAuditPaymentReconciliationSafety(t *testing.T) {
	env = s7bNewEnv(t)
	for _, scenario := range []string{"pending_keeps_unpaid", "currency_mismatch_held", "success_after_failure_held", "late_success_after_restock_held", "pending_then_success", "tenant_mismatch_rejected", "unknown_event_ignored", "confirmation_failure_rolls_back"} {
		t.Run(scenario, func(t *testing.T) {
			biz := env.dbw.factory.Business()
			prod := env.dbw.factory.Product(biz.ID, harness.WithStock(5), harness.WithPrice("25.50"))
			cust := env.dbw.factory.Customer(biz.ID)
			conv := env.dbw.factory.Conversation(biz.ID, cust.Phone, harness.WithLinkedCustomer(cust.ID), harness.WithState("CHECKOUT"))
			orderID := s7bCheckoutOrder(t, biz.ID, cust.ID, conv.ID, cust.Phone, "wamid.safe."+scenario, prod.ID[:8])
			evt := s7bChargeEvent(orderID, cust.Phone, biz.ID, "success")
			wantOrder, wantPayment, manual := "CONFIRMED", "SUCCESS", false
			switch scenario {
			case "pending_keeps_unpaid":
				evt.Status = "pending"
				evt.Event = "charge.pending"
				wantPayment = "PENDING"
			case "currency_mismatch_held":
				evt.Currency = "USD"
				manual = true
			case "success_after_failure_held":
				if err := workers.HandlePaymentEvent(ctx(), s7bPaymentDeps(), s7bChargeEvent(orderID, cust.Phone, biz.ID, "failed")); err != nil {
					t.Fatal(err)
				}
				wantOrder = "CANCELLED"
				manual = true
			case "late_success_after_restock_held":
				if _, err := env.dbw.pool.Exec(ctx(), `UPDATE orders SET status='CANCELLED',stock_restored_at=CURRENT_TIMESTAMP WHERE id=$1`, orderID); err != nil {
					t.Fatal(err)
				}
				if _, err := env.dbw.pool.Exec(ctx(), `UPDATE products SET stock=stock+2 WHERE id=$1`, prod.ID); err != nil {
					t.Fatal(err)
				}
				wantOrder = "CANCELLED"
				manual = true
			case "pending_then_success":
				pending := evt
				pending.Event = "charge.pending"
				pending.Status = "pending"
				if err := workers.HandlePaymentEvent(ctx(), s7bPaymentDeps(), pending); err != nil {
					t.Fatal(err)
				}
				wantOrder = "PAID"
			case "tenant_mismatch_rejected":
				evt.BusinessID = env.dbw.factory.Business().ID
				if err := workers.HandlePaymentEvent(ctx(), s7bPaymentDeps(), evt); err == nil {
					t.Fatal("tenant mismatch must be rejected")
				}
				if n := s7bScalarInt(t, `SELECT COUNT(*) FROM payments WHERE external_reference=$1`, orderID); n != 0 {
					t.Fatal("mismatched tenant created receipt")
				}
				return
			case "unknown_event_ignored":
				evt.Event = "transfer.unrelated"
				if err := workers.HandlePaymentEvent(ctx(), s7bPaymentDeps(), evt); err != nil {
					t.Fatal(err)
				}
				if n := s7bScalarInt(t, `SELECT COUNT(*) FROM payments WHERE external_reference=$1`, orderID); n != 0 {
					t.Fatal("unknown event created receipt")
				}
				return
			case "confirmation_failure_rolls_back":
				if _, err := env.dbw.pool.Exec(ctx(), `CREATE FUNCTION audit_reject_confirmation() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected outbound failure'; END $$; CREATE TRIGGER audit_reject_confirmation BEFORE INSERT ON outbound_messages FOR EACH ROW EXECUTE FUNCTION audit_reject_confirmation()`); err != nil {
					t.Fatal(err)
				}
				if err := workers.HandlePaymentEvent(ctx(), s7bPaymentDeps(), evt); err == nil {
					t.Fatal("injected invoice failure did not fail")
				}
				if got := s7bScalarString(t, `SELECT status::text FROM orders WHERE id=$1`, orderID); got != "CONFIRMED" {
					t.Fatalf("partial order state %s", got)
				}
				if n := s7bScalarInt(t, `SELECT COUNT(*) FROM payments WHERE external_reference=$1`, orderID); n != 0 {
					t.Fatal("partial ledger survived rollback")
				}
				if _, err := env.dbw.pool.Exec(ctx(), `DROP TRIGGER audit_reject_confirmation ON outbound_messages; DROP FUNCTION audit_reject_confirmation()`); err != nil {
					t.Fatal(err)
				}
				wantOrder = "PAID"
			}
			if err := workers.HandlePaymentEvent(ctx(), s7bPaymentDeps(), evt); err != nil {
				t.Fatal(err)
			}
			if got := s7bScalarString(t, `SELECT status::text FROM orders WHERE id=$1`, orderID); got != wantOrder {
				t.Fatalf("order=%s want=%s", got, wantOrder)
			}
			if got := s7bScalarString(t, `SELECT status::text FROM payments WHERE external_reference=$1`, orderID); got != wantPayment {
				t.Fatalf("payment=%s want=%s", got, wantPayment)
			}
			if got := s7bScalarInt(t, `SELECT COUNT(*) FROM payments WHERE external_reference=$1 AND reconciliation_required`, orderID); (got == 1) != manual {
				t.Fatalf("manual hold=%d want=%t", got, manual)
			}
			if scenario == "late_success_after_restock_held" && s7bScalarInt(t, `SELECT stock FROM products WHERE id=$1`, prod.ID) != 5 {
				t.Fatal("late payment changed released stock")
			}
			// Replaying any outcome must be harmless and preserve one ledger row.
			if err := workers.HandlePaymentEvent(ctx(), s7bPaymentDeps(), evt); err != nil {
				t.Fatal(err)
			}
			if n := s7bScalarInt(t, `SELECT COUNT(*) FROM payments WHERE external_reference=$1`, orderID); n != 1 {
				t.Fatalf("receipts=%d", n)
			}
		})
	}
}

func TestPaymentInvoiceFailureRollsBackURLAndReplayRepairsLegacyMarker(t *testing.T) {
	env = s7bNewEnv(t)
	biz := env.dbw.factory.Business()
	prod := env.dbw.factory.Product(biz.ID, harness.WithStock(5), harness.WithPrice("25.50"))
	cust := env.dbw.factory.Customer(biz.ID)
	conv := env.dbw.factory.Conversation(biz.ID, cust.Phone, harness.WithLinkedCustomer(cust.ID), harness.WithState("CHECKOUT"))
	id := s7bCheckoutOrder(t, biz.ID, cust.ID, conv.ID, cust.Phone, "invoice-crash", prod.ID[:8])
	evt := s7bReadOrderCreatedEvent(t, id)
	fake := &paystackFake{}
	deps := workers.PaymentInitDeps{Pool: env.dbw.pool, Publisher: env.publisher, Paystack: fake}
	s7bExec(t, `CREATE FUNCTION reject_invoice() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected invoice persistence failure'; END $$; CREATE TRIGGER reject_invoice BEFORE INSERT ON outbound_messages FOR EACH ROW EXECUTE FUNCTION reject_invoice()`)
	if err := workers.HandlePaymentInit(ctx(), deps, evt); err == nil {
		t.Fatal("expected invoice write failure")
	}
	if value := s7bScalarString(t, `SELECT COALESCE(payment_url,'') FROM orders WHERE id=$1`, id); value != "" {
		t.Fatal("URL committed without invoice")
	}
	s7bExec(t, `DROP TRIGGER reject_invoice ON outbound_messages; DROP FUNCTION reject_invoice()`)
	// Repair an older URL marker without reinitializing a provider transaction.
	s7bExec(t, `UPDATE orders SET payment_url='https://checkout.example/existing' WHERE id=$1`, id)
	before := fake.count()
	for i := 0; i < 2; i++ {
		if err := workers.HandlePaymentInit(ctx(), deps, evt); err != nil {
			t.Fatal(err)
		}
	}
	if fake.count() != before {
		t.Fatal("reinitialised an existing payment")
	}
	if n := s7bScalarInt(t, `SELECT count(*) FROM outbound_messages WHERE delivery_key=$1`, "invoice:"+id); n != 1 {
		t.Fatalf("invoice rows=%d", n)
	}
}

func TestTransferOutcomesFinalizeOnlyPayoutAndReversalIsFinal(t *testing.T) {
	env = s7bNewEnv(t)
	biz := env.dbw.factory.Business()
	s7bExec(t, `INSERT INTO payouts(id,business_id,amount,currency,status,reference,updated_at) VALUES('audit-payout',$1,40,'GHS','PENDING','payout:stable',CURRENT_TIMESTAMP)`, biz.ID)
	for _, kind := range []string{"transfer.success", "transfer.failed", "transfer.reversed", "transfer.success"} {
		evt := paystack.NormalisedPaymentEvent{Provider: "paystack", Event: kind, Reference: "payout:stable", AmountMinor: 4000, Currency: "GHS", BusinessID: biz.ID, TransferCode: "TRF_stable"}
		if err := workers.HandlePaymentEvent(ctx(), s7bPaymentDeps(), evt); err != nil {
			t.Fatal(err)
		}
		want := "SUCCESS"
		if kind == "transfer.reversed" || s7bScalarInt(t, `SELECT count(*) FROM payouts WHERE transfer_reversed_at IS NOT NULL`) > 0 {
			want = "FAILED"
		}
		if got := s7bScalarString(t, `SELECT status::text FROM payouts WHERE id='audit-payout'`); got != want {
			t.Fatalf("%s produced %s want %s", kind, got, want)
		}
	}
	if n := s7bScalarInt(t, `SELECT count(*) FROM payments`); n != 0 {
		t.Fatalf("transfer created %d customer receipts", n)
	}
}

func TestCheckoutCannotReplayConfirmationFromBeforeHumanTakeover(t *testing.T) {
	env = s7bNewEnv(t)
	biz := env.dbw.factory.Business()
	prod := env.dbw.factory.Product(biz.ID, harness.WithStock(5), harness.WithPrice("25.50"))
	cust := env.dbw.factory.Customer(biz.ID)
	conv := env.dbw.factory.Conversation(biz.ID, cust.Phone, harness.WithLinkedCustomer(cust.ID), harness.WithState("CHECKOUT"))
	job := s7bPrepareCheckoutJob(t, s7bCheckoutJob(biz.ID, cust.ID, conv.ID, cust.Phone, "pre-takeover-confirmation", []workers.DetectedItem{{ProductID: prod.ID[:8], Quantity: 2}}))
	s7bExec(t, `UPDATE conversations SET processing_generation=processing_generation+2,state='LEAD' WHERE id=$1`, conv.ID)
	if err := workers.HandleCheckout(ctx(), env.checkout, job); err != nil {
		t.Fatal(err)
	}
	if n := s7bScalarInt(t, `SELECT count(*) FROM orders WHERE conversation_id=$1`, conv.ID); n != 0 {
		t.Fatalf("stale confirmation created %d orders", n)
	}
}
