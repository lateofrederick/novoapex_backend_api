package sms

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestArkeselSendSuccess(t *testing.T) {
	var gotKey string
	var gotBody map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v2/sms/send" {
			t.Errorf("path = %s, want /api/v2/sms/send", r.URL.Path)
		}
		gotKey = r.Header.Get("api-key")
		_ = json.NewDecoder(r.Body).Decode(&gotBody)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":[]}`))
	}))
	defer srv.Close()

	c := New(Config{Provider: "arkesel", SenderID: "Intellnovo", APIKey: "secret-key", BaseURL: srv.URL})
	if err := c.SendSMS(context.Background(), "+233241234567", "123456 is your Intellnovo verification code."); err != nil {
		t.Fatalf("SendSMS: %v", err)
	}
	if gotKey != "secret-key" {
		t.Errorf("api-key = %q, want secret-key", gotKey)
	}
	if gotBody["sender"] != "Intellnovo" {
		t.Errorf("sender = %v, want Intellnovo", gotBody["sender"])
	}
	recipients, _ := gotBody["recipients"].([]any)
	if len(recipients) != 1 || recipients[0] != "233241234567" {
		t.Errorf("recipients = %v, want [233241234567]", gotBody["recipients"])
	}
}

func TestArkeselProviderRejection(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte(`{"status":"error","message":"insufficient balance"}`))
	}))
	defer srv.Close()

	c := New(Config{Provider: "arkesel", APIKey: "secret-key", BaseURL: srv.URL})
	err := c.SendSMS(context.Background(), "+233241234567", "msg")
	if err == nil || !strings.Contains(err.Error(), "502") {
		t.Fatalf("expected 502 error, got %v", err)
	}
}

func TestNewReturnsNilWithoutAPIKey(t *testing.T) {
	if c := New(Config{Provider: "arkesel"}); c != nil {
		t.Fatalf("expected nil client when APIKey is empty, got %+v", c)
	}
}
