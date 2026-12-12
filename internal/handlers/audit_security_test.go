package handlers

import (
	"github.com/novoapex/novoapex-backend-api/internal/auth"
	"net/http"
	"testing"
)

func TestAuditSecurityArbitraryEmailCannotAuthenticateOwnerPhone(t *testing.T) {
	kv := newS3FakeKV()
	deps := s3_deps(kv, nil, s3MailerFunc(func(string, string) error { t.Fatal("attacker email received login code"); return nil }), s3WAFunc(func(string, string, string, string, string) error { t.Fatal("rejected email request delivered"); return nil }))
	const phone = "+233200009999"
	rec := s3_request(s3_mount(t, deps), http.MethodPost, "/auth/request-otp", map[string]any{"phone": phone, "email": "attacker@example.com", "deliveryMethod": "email"}, "", "")
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("request OTP: %d %s", rec.Code, rec.Body.String())
	}
	if _, exists := kv.value(auth.OTPCodeKey(phone)); exists {
		t.Fatal("rejected request created phone challenge")
	}
}

func TestAuthDefaultOTPProvesPhonePossession(t *testing.T) {
	kv := newS3FakeKV()
	const phone = "+233200009998"
	delivered := ""
	deps := s3_deps(kv, nil, s3MailerFunc(func(string, string) error { t.Fatal("default must not use email"); return nil }), s3WAFunc(func(_ string, to, _, _, code string) error {
		if to != phone {
			t.Fatalf("recipient=%s", to)
		}
		delivered = code
		return nil
	}))
	rec := s3_request(s3_mount(t, deps), http.MethodPost, "/auth/request-otp", map[string]any{"phone": phone}, "", "")
	if rec.Code != http.StatusOK || delivered == "" {
		t.Fatalf("request OTP: %d %s", rec.Code, rec.Body.String())
	}
}
