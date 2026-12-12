package httpx_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/novoapex/novoapex-backend-api/internal/httpx"
)

func s3ThrottleHandler(name string, limit int, window time.Duration, hits *int) http.Handler {
	base := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if hits != nil {
			*hits++
		}
		w.WriteHeader(http.StatusOK)
	})
	return httpx.NewThrottler(name, limit, window).Middleware(base)
}

func s3ThrottleReq(t *testing.T, h http.Handler, ip string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/auth/request-otp", nil)
	req.RemoteAddr = ip + ":12345"
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// The 6th request inside one minute crosses limit 5 -> blocked with the
// @nestjs/throttler default message through the AllExceptionsFilter envelope.
func TestS3_Throttle_SixthRequestBlocked(t *testing.T) {
	var hits int
	h := s3ThrottleHandler("AuthController-requestOtp-default", 5, time.Minute, &hits)

	statuses := make([]int, 0, 7)
	for i := 0; i < 6; i++ {
		rec := s3ThrottleReq(t, h, "10.1.1.1")
		statuses = append(statuses, rec.Code)
		if i < 5 {
			if got := rec.Header().Get("X-RateLimit-Limit"); got != "5" {
				t.Fatalf("hit %d X-RateLimit-Limit = %q", i, got)
			}
			if want := strconv.Itoa(5 - (i + 1)); rec.Header().Get("X-RateLimit-Remaining") != want {
				t.Fatalf("hit %d remaining = %q, want %q", i, rec.Header().Get("X-RateLimit-Remaining"), want)
			}
		}
	}
	wantStatuses := []int{200, 200, 200, 200, 200, 429}
	for i := range wantStatuses {
		if statuses[i] != wantStatuses[i] {
			t.Fatalf("statuses = %v, want %v", statuses, wantStatuses)
		}
	}

	rec := s3ThrottleReq(t, h, "10.1.1.1")
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("blocked request status %d", rec.Code)
	}
	if ra := rec.Header().Get("Retry-After"); ra == "" || ra == "0" {
		t.Fatalf("Retry-After header missing/zero: %q", ra)
	}

	var body struct {
		StatusCode int    `json:"statusCode"`
		Timestamp  string `json:"timestamp"`
		Path       string `json:"path"`
		Message    string `json:"message"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode: %v (%s)", err, rec.Body)
	}
	if body.StatusCode != 429 ||
		body.Message != "ThrottlerException: Too Many Requests" ||
		body.Path != "/auth/request-otp" ||
		body.Timestamp == "" {
		t.Fatalf("429 body mismatch: %+v", body)
	}
}

// Trackers are independent: another IP keeps its own budget (req.ip keying).
func TestS3_Throttle_IPKeying(t *testing.T) {
	h := s3ThrottleHandler("AuthController-verifyOtp-default", 5, time.Minute, nil)
	for i := 0; i < 5; i++ {
		if rec := s3ThrottleReq(t, h, "10.2.0.1"); rec.Code != 200 {
			t.Fatalf("ip A hit %d = %d", i, rec.Code)
		}
	}
	if rec := s3ThrottleReq(t, h, "10.2.0.1"); rec.Code != 429 {
		t.Fatal("ip A should be blocked")
	}
	if rec := s3ThrottleReq(t, h, "10.2.0.2"); rec.Code != 200 {
		t.Fatalf("ip B must have a fresh budget, got %d", rec.Code)
	}
}

func TestThrottleTrustedProxyChain(t *testing.T) {
	proxy, err := httpx.TrustedProxies([]string{"172.31.0.9/32"})
	if err != nil {
		t.Fatal(err)
	}
	h := proxy(s3ThrottleHandler("audit-trusted", 1, time.Minute, nil))
	do := func(xff, remote string) int {
		req := httptest.NewRequest(http.MethodPost, "/auth/request-otp", nil)
		req.RemoteAddr = remote
		req.Header.Set("X-Forwarded-For", xff)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	if got := do("198.51.100.3, 203.0.113.7", "172.31.0.9:4444"); got != 200 {
		t.Fatal(got)
	}
	// A spoofed prefix cannot reset the actual edge client's budget.
	if got := do("198.51.100.4, 203.0.113.7", "172.31.0.9:4444"); got != 429 {
		t.Fatalf("spoofed prefix=%d", got)
	}
	if got := do("203.0.113.8", "172.31.0.9:4444"); got != 200 {
		t.Fatalf("distinct trusted client=%d", got)
	}
	if got := do("203.0.113.9", "198.51.100.20:4444"); got != 200 {
		t.Fatal(got)
	}
	if got := do("203.0.113.10", "198.51.100.20:4444"); got != 429 {
		t.Fatalf("untrusted header reset budget=%d", got)
	}
}

func TestTrustedProxyRejectsInvalidConfiguration(t *testing.T) {
	if _, err := httpx.TrustedProxies([]string{"invalid"}); err == nil {
		t.Fatal("invalid CIDR accepted")
	}
}

// Names isolate buckets per route even for the same tracker, mirroring Nest's
// `${class}-${handler}-${name}` generateKey prefix.
func TestS3_Throttle_NamesIsolateBuckets(t *testing.T) {
	var hits int
	a := s3ThrottleHandler("AuthController-requestOtp-default", 1, time.Minute, &hits)
	b := s3ThrottleHandler("AuthController-verifyOtp-default", 1, time.Minute, &hits)

	if rec := s3ThrottleReq(t, a, "10.3.0.1"); rec.Code != 200 {
		t.Fatal("route A first")
	}
	if rec := s3ThrottleReq(t, a, "10.3.0.1"); rec.Code != 429 {
		t.Fatal("route A second must block")
	}
	if rec := s3ThrottleReq(t, b, "10.3.0.1"); rec.Code != 200 {
		t.Fatal("route B must not inherit route A's counter")
	}
}

// After one full window the hits decay out and requests pass again
// (setExpirationTime's setTimeout semantics).
func TestS3_Throttle_WindowDecayReleases(t *testing.T) {
	var hits int
	window := 40 * time.Millisecond
	h := s3ThrottleHandler("s3-decay-test", 2, window, &hits)

	for i := 0; i < 2; i++ {
		s3ThrottleReq(t, h, "10.4.0.1")
	}
	if rec := s3ThrottleReq(t, h, "10.4.0.1"); rec.Code != 429 {
		t.Fatal("third immediate request must block")
	}

	time.Sleep(3 * window / 2)

	if rec := s3ThrottleReq(t, h, "10.4.0.1"); rec.Code != 200 {
		t.Fatalf("after decay release, status=%d body=%s", rec.Code, rec.Body)
	}
}
