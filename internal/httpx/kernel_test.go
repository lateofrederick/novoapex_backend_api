package httpx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestKernel_SmokeHealth(t *testing.T) {
	k := New()
	k.MountHealth(HealthDeps{DB: fakePinger{}, Redis: fakePinger{}})

	srv := httptest.NewServer(k.Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	var out map[string]any
	if err := json.Unmarshal(body, &out); err != nil {
		t.Fatalf("decode %q: %v", body, err)
	}
	if out["status"] != "ok" {
		t.Errorf("status = %v", out["status"])
	}
}

func TestKernel_StartAndShutdown(t *testing.T) {
	k := New()
	k.MountHealth(HealthDeps{DB: fakePinger{}, Redis: fakePinger{}})

	srv, err := k.Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("start: %v", err)
	}

	addr := srv.Addr
	resp, err := http.Get("http://" + addr + "/health/live")
	if err != nil {
		t.Fatalf("GET /health/live: %v", err)
	}
	resp.Body.Close() //nolint:errcheck // probe response
	if resp.StatusCode != http.StatusOK {
		t.Errorf("/health/live status = %d", resp.StatusCode)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := Shutdown(shutdownCtx, srv); err != nil {
		t.Errorf("shutdown: %v", err)
	}
}

func TestKernel_Recoverer(t *testing.T) {
	k := New()
	panicRoute := "/krn-panic-test-" + t.Name()
	k.Router.Get(panicRoute, func(w http.ResponseWriter, _ *http.Request) {
		panic("boom")
	})

	srv := httptest.NewServer(k.Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + panicRoute)
	if err != nil {
		t.Fatalf("request after panic failed (server died?): %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Errorf("status = %d, want 500 from Recoverer", resp.StatusCode)
	}

	resp2, err := http.Get(srv.URL + panicRoute)
	if err != nil {
		t.Fatalf("second request: %v", err)
	}
	_ = resp2.Body.Close()
}

func TestShutdown_NilServer(t *testing.T) {
	if err := Shutdown(context.Background(), nil); !errors.Is(err, nil) {
		t.Errorf("nil server shutdown = %v, want nil", err)
	}
}

func TestKernelRejectsOversizedWebhookBeforeHandler(t *testing.T) {
	for _, chunked := range []bool{false, true} {
		t.Run(fmt.Sprint(chunked), func(t *testing.T) {
			k := New()
			called := false
			k.Router.Post("/webhooks/payments/paystack", func(w http.ResponseWriter, r *http.Request) {
				called = true
				_, _ = io.ReadAll(r.Body)
				w.WriteHeader(http.StatusOK)
			})
			r := httptest.NewRequest(http.MethodPost, "/webhooks/payments/paystack", strings.NewReader(strings.Repeat("x", int(MaxWebhookBodyBytes+1))))
			if chunked {
				r.ContentLength = -1
			}
			w := httptest.NewRecorder()
			k.Handler().ServeHTTP(w, r)
			if w.Code != http.StatusRequestEntityTooLarge || called {
				t.Fatalf("status=%d handler=%v", w.Code, called)
			}
		})
	}
}

func TestKernelPreservesWebhookSignatureBytes(t *testing.T) {
	k := New()
	const body = `{ "event": "charge.success" }`
	k.Router.Post("/webhooks/payments/paystack", func(w http.ResponseWriter, r *http.Request) {
		got, _ := io.ReadAll(r.Body)
		if string(got) != body {
			t.Fatalf("raw bytes changed: %s", got)
		}
		w.WriteHeader(http.StatusNoContent)
	})
	r := httptest.NewRequest(http.MethodPost, "/webhooks/payments/paystack", strings.NewReader(body))
	r.ContentLength = -1
	w := httptest.NewRecorder()
	k.Handler().ServeHTTP(w, r)
	if w.Code != http.StatusNoContent {
		t.Fatal(w.Code)
	}
}
