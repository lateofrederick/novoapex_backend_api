package httpx_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/novoapex/novoapex-backend-api/internal/httpx"
)

// Regression tests for the forwarding-header and resource-path audit findings.
func TestAuditSecurityUntrustedForwardedForCannotResetOTPBudget(t *testing.T) {
	h := httpx.NewThrottler("audit-otp", 1, time.Minute).Middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	for i := 0; i < 2; i++ {
		r := httptest.NewRequest(http.MethodPost, "/auth/request-otp", nil)
		r.RemoteAddr = "198.51.100.20:4000"
		r.Header.Set("X-Forwarded-For", fmt.Sprintf("203.0.113.%d", i+1))
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if i == 1 && w.Code != http.StatusTooManyRequests {
			t.Fatalf("same untrusted peer bypassed OTP budget by changing X-Forwarded-For: got %d, want 429", w.Code)
		}
	}
}

func TestAuditSecurityResourceIDsShareRouteBudget(t *testing.T) {
	h := httpx.NewThrottler("audit-resources", 1, time.Minute).PerRouteMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	for i := 0; i < 2; i++ {
		r := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/customers/customer-%d", i), nil)
		r.RemoteAddr = "198.51.100.20:4000"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if i == 1 && w.Code != http.StatusTooManyRequests {
			t.Fatalf("varying resource ID bypassed one logical route's budget: got %d, want 429", w.Code)
		}
	}
}
