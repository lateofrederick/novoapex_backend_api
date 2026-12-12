package auth_test

// Integration test against a REAL redis (testcontainers), guarded: skipped
// when docker is unavailable. Mirrors T3.1/T3.2's store semantics on actual
// Redis MULTI/EXPIRE/INCR machinery via the go-redis TxPipeline adapter.

import (
	"context"
	"fmt"
	"github.com/novoapex/novoapex-backend-api/internal/httpx"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/novoapex/novoapex-backend-api/internal/auth"
)

func s3StartRedis(t *testing.T) *redis.Client {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	ctr, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "redis:7-alpine",
			ExposedPorts: []string{"6379/tcp"},
			WaitingFor:   wait.ForListeningPort("6379/tcp"),
		},
		Started: true,
	})
	if err != nil {
		t.Fatalf("docker unavailable or redis failed to start (%v)", err)
	}
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })

	host, err := ctr.Host(ctx)
	if err != nil {
		t.Fatalf("redis host: %v", err)
	}
	port, err := ctr.MappedPort(ctx, "6379/tcp")
	if err != nil {
		t.Fatalf("redis port: %v", err)
	}

	client := redis.NewClient(&redis.Options{Addr: fmt.Sprintf("%s:%s", host, port.Port())})
	t.Cleanup(func() { _ = client.Close() })
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("redis ping: %v", err)
	}
	return client
}

func TestS3_OTPAgainstRealRedis(t *testing.T) {
	rdb := s3StartRedis(t)
	store := auth.NewGoRedisAdapterWithSecret(rdb, "test-hmac-secret-32-chars-minimum!")
	ctx := context.Background()
	const phone = "+233200000100"

	code, err := auth.Generate(ctx, store, phone)
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if len(code) != 6 {
		t.Fatalf("code %q not 6 digits", code)
	}

	// Raw redis view: HMAC-SHA256 digest stored (never plaintext) with ~300s TTL; no attempts key.
	got, err := rdb.Get(ctx, auth.OTPCodeKey(phone)).Result()
	wantDigest := auth.HashCode("test-hmac-secret-32-chars-minimum!", phone, code)
	if err != nil || got != wantDigest || got == code {
		t.Fatalf("GET otp key = (%q,%v), want HMAC digest %q (never plaintext %q)", got, err, wantDigest, code)
	}
	ttl, err := rdb.TTL(ctx, auth.OTPCodeKey(phone)).Result()
	if err != nil || ttl <= 0 || ttl > auth.OTPTTL {
		t.Fatalf("TTL = %v err=%v, want in (0,300s]", ttl, err)
	}
	if n, _ := rdb.Exists(ctx, auth.OTPAttemptsKey(phone)).Result(); n != 0 {
		t.Fatal("attempts key must not exist after Generate")
	}

	// Wrong codes 1..4 keep the code alive; 5th wrong code burns the active code.
	for i := 1; i <= auth.MaxAttempts; i++ {
		ok, err := auth.Verify(ctx, store, phone, "000000")
		if err != nil || ok {
			t.Fatalf("wrong attempt %d = (%v,%v)", i, ok, err)
		}
	}
	if n, _ := rdb.Exists(ctx, auth.OTPCodeKey(phone), auth.OTPAttemptsKey(phone)).Result(); n != 0 {
		t.Fatal("5th wrong attempt must burn active code and per-code attempts key")
	}

	// Resending a fresh code resets per-code attempts, NOT the cross-resend failure counter.
	freshCode, err := auth.Generate(ctx, store, phone)
	if err != nil {
		t.Fatal(err)
	}
	// 5 more wrong attempts across the resent code reaches 10 total -> 1h lockout.
	var lockErr *auth.ErrOTPLockedOut
	for i := 1; i <= auth.MaxAttempts; i++ {
		ok, err := auth.Verify(ctx, store, phone, "000000")
		if ok {
			t.Fatalf("wrong attempt %d accepted", i)
		}
		if i < auth.MaxAttempts && err != nil {
			t.Fatalf("unexpected error before 10th failure: %v", err)
		}
		if i == auth.MaxAttempts {
			if err == nil {
				t.Fatal("10th wrong attempt across resends must trigger lockout")
			}
			var okCast bool
			lockErr, okCast = err.(*auth.ErrOTPLockedOut)
			if !okCast || lockErr.RetryAfter <= 0 {
				t.Fatalf("want *ErrOTPLockedOut with RetryAfter > 0, got %T %v", err, err)
			}
		}
	}

	// Resending again must NOT clear lockout; even the brand-new valid code is locked out.
	newCode, err := auth.Generate(ctx, store, phone)
	if err != nil {
		t.Fatal(err)
	}
	ok, err := auth.Verify(ctx, store, phone, newCode)
	if ok || err == nil {
		t.Fatalf("resend must not clear lockout: ok=%v err=%v", ok, err)
	}
	_ = freshCode

	// A separate phone number verifies cleanly with its own code.
	const phone2 = "+233200000101"
	code2, err := auth.Generate(ctx, store, phone2)
	if err != nil {
		t.Fatal(err)
	}
	ok, err = auth.Verify(ctx, store, phone2, code2)
	if err != nil || !ok {
		t.Fatalf("fresh phone2 code must verify (%v,%v)", ok, err)
	}
	_ = newCode
}

func TestOTPPerPhoneSendLimitsAndSMSCap(t *testing.T) {
	rdb := s3StartRedis(t)
	store := auth.NewGoRedisAdapterWithSecret(rdb, "secret")
	ctx := context.Background()
	const phone = "+233241234567"

	// 1st send succeeds; immediate 2nd hits 30s cooldown.
	if retry, err := store.CheckAndRecordSend(ctx, phone); err != nil || retry != 0 {
		t.Fatalf("1st send = (%d, %v), want (0, nil)", retry, err)
	}
	if retry, err := store.CheckAndRecordSend(ctx, phone); err != nil || retry <= 0 || retry > 30 {
		t.Fatalf("2nd send during cooldown = (%d, %v), want (1..30, nil)", retry, err)
	}

	// Simulate cooldown expiry 4 more times -> 5 total in 1h allowed, 6th blocked by hourly cap.
	for i := 2; i <= auth.OTPMaxSendsPerHour; i++ {
		_ = rdb.Del(ctx, auth.OTPCooldownKey(phone)).Err()
		if retry, err := store.CheckAndRecordSend(ctx, phone); err != nil || retry != 0 {
			t.Fatalf("send %d = (%d, %v), want (0, nil)", i, retry, err)
		}
	}
	_ = rdb.Del(ctx, auth.OTPCooldownKey(phone)).Err()
	if retry, err := store.CheckAndRecordSend(ctx, phone); err != nil || retry <= 0 {
		t.Fatalf("6th send in 1h = (%d, %v), want (>0, nil)", retry, err)
	}

	// Global daily SMS cap: cap=2 allows 2, rejects 3rd.
	for i := 1; i <= 2; i++ {
		allowed, count, err := store.CheckAndRecordSMSDailyCap(ctx, 2)
		if err != nil || !allowed || count != int64(i) {
			t.Fatalf("sms cap %d = (%v, %d, %v), want (true, %d, nil)", i, allowed, count, err, i)
		}
	}
	allowed, count, err := store.CheckAndRecordSMSDailyCap(ctx, 2)
	if err != nil || allowed || count != 2 {
		t.Fatalf("sms cap 3 = (%v, %d, %v), want (false, 2, nil)", allowed, count, err)
	}
}

func TestOTPConcurrentVerificationConsumesCodeOnce(t *testing.T) {
	rdb := s3StartRedis(t)
	store := auth.NewGoRedisAdapter(rdb)
	const phone = "+233200000777"
	if err := auth.Store(t.Context(), store, phone, "123456"); err != nil {
		t.Fatal(err)
	}
	var accepted atomic.Int32
	var wg sync.WaitGroup
	for range 20 {
		wg.Go(func() {
			ok, err := auth.Verify(t.Context(), store, phone, "123456")
			if err != nil {
				t.Error(err)
			}
			if ok {
				accepted.Add(1)
			}
		})
	}
	wg.Wait()
	if got := accepted.Load(); got != 1 {
		t.Fatalf("one challenge minted %d sessions", got)
	}
}

func TestHTTPRateLimitSharedAcrossReplicas(t *testing.T) {
	rdb := s3StartRedis(t)
	handler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	a := httpx.NewThrottler("shared-otp-audit", 1, time.Minute).WithRedis(rdb).Middleware(handler)
	b := httpx.NewThrottler("shared-otp-audit", 1, time.Minute).WithRedis(rdb).Middleware(handler)
	request := func(h http.Handler) int {
		r := httptest.NewRequest(http.MethodPost, "/auth/request-otp", nil)
		r.RemoteAddr = "198.51.100.10:1234"
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w.Code
	}
	if got := request(a); got != http.StatusNoContent {
		t.Fatalf("first replica=%d", got)
	}
	if got := request(b); got != http.StatusTooManyRequests {
		t.Fatalf("second replica reset shared budget: %d", got)
	}
	if err := rdb.Close(); err != nil {
		t.Fatal(err)
	}
	if got := request(a); got != http.StatusServiceUnavailable {
		t.Fatalf("Redis failure bypassed rate limit: %d", got)
	}
}
