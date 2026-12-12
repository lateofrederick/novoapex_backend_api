// Package sms provides Ghana SMS aggregator adapters (Arkesel, Hubtel, mNotify)
// behind a minimal SendSMS method for OTP fallback delivery.
package sms

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	DefaultArkeselBaseURL = "https://sms.arkesel.com"
	DefaultMNotifyBaseURL = "https://api.mnotify.com"
	DefaultSenderID       = "Intellnovo"

	defaultTimeout = 15 * time.Second
)

// Config configures the SMS provider client.
type Config struct {
	Provider string // "arkesel" (default) or "mnotify"
	SenderID string // e.g. "Intellnovo"
	APIKey   string
	BaseURL  string // optional override for tests or custom endpoints
	HTTP     *http.Client
}

// Client sends transactional SMS messages through a Ghana SMS aggregator.
type Client struct {
	provider string
	senderID string
	apiKey   string
	baseURL  string
	http     *http.Client
}

// New constructs an SMS client from cfg. Returns nil when APIKey is empty so
// callers can treat SMS as unconfigured without failing startup.
func New(cfg Config) *Client {
	if strings.TrimSpace(cfg.APIKey) == "" {
		return nil
	}
	provider := strings.ToLower(strings.TrimSpace(cfg.Provider))
	if provider == "" {
		provider = "arkesel"
	}
	senderID := strings.TrimSpace(cfg.SenderID)
	if senderID == "" {
		senderID = DefaultSenderID
	}
	baseURL := strings.TrimSuffix(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		switch provider {
		case "mnotify":
			baseURL = DefaultMNotifyBaseURL
		default:
			baseURL = DefaultArkeselBaseURL
		}
	}
	httpClient := cfg.HTTP
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultTimeout}
	}
	return &Client{
		provider: provider,
		senderID: senderID,
		apiKey:   cfg.APIKey,
		baseURL:  baseURL,
		http:     httpClient,
	}
}

// SendSMS delivers message to an E.164 recipient phone number.
func (c *Client) SendSMS(ctx context.Context, to, message string) error {
	if c == nil || c.apiKey == "" {
		return errors.New("sms: provider is not configured")
	}
	switch c.provider {
	case "arkesel":
		return c.sendArkesel(ctx, to, message)
	case "mnotify":
		return c.sendMNotify(ctx, to, message)
	default:
		return fmt.Errorf("sms: unsupported provider %q", c.provider)
	}
}

// sendArkesel calls Arkesel SMS API v2:
// POST /api/v2/sms/send with header `api-key` and JSON {sender, message, recipients}.
func (c *Client) sendArkesel(ctx context.Context, to, message string) error {
	payload := struct {
		Sender     string   `json:"sender"`
		Message    string   `json:"message"`
		Recipients []string `json:"recipients"`
	}{
		Sender:     c.senderID,
		Message:    message,
		Recipients: []string{strings.TrimPrefix(to, "+")},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("sms: encode arkesel payload: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/v2/sms/send", bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("sms: build arkesel request: %w", err)
	}
	req.Header.Set("api-key", c.apiKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("sms: arkesel request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("sms: arkesel status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var parsed struct {
		Status  string `json:"status"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &parsed); err == nil && parsed.Status != "" && !strings.EqualFold(parsed.Status, "success") {
		return fmt.Errorf("sms: arkesel rejected send: %s", parsed.Message)
	}
	return nil
}

// sendMNotify calls mNotify Quick SMS API:
// POST /api/sms/quick?key=<APIKey> with JSON {recipient, sender, message}.
func (c *Client) sendMNotify(ctx context.Context, to, message string) error {
	payload := struct {
		Recipient []string `json:"recipient"`
		Sender    string   `json:"sender"`
		Message   string   `json:"message"`
	}{
		Recipient: []string{strings.TrimPrefix(to, "+")},
		Sender:    c.senderID,
		Message:   message,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("sms: encode mnotify payload: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/sms/quick?key="+c.apiKey, bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("sms: build mnotify request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("sms: mnotify request failed: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("sms: mnotify status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var parsed struct {
		Status  string `json:"status"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &parsed); err == nil && parsed.Status != "" && !strings.EqualFold(parsed.Status, "success") {
		return fmt.Errorf("sms: mnotify rejected send: %s", parsed.Message)
	}
	return nil
}
