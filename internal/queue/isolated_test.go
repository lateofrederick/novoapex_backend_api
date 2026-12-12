package queue

import (
	"context"
	"github.com/novoapex/novoapex-backend-api/internal/harness"
	"testing"
	"time"
)

func TestIsolatedWorkersProcessPaymentWhileModelCapacityIsSaturated(t *testing.T) {
	h := s6Harness(t)
	server := NewIsolatedServer(ServerConfig{RedisAddr: h.RedisAddr, RedisPass: harness.RedisPassword, Concurrency: 1}, 1)
	defer func() { _ = server.Close() }()
	entered := make(chan struct{})
	release := make(chan struct{})
	paid := make(chan struct{}, 1)
	server.Register(TaskOrchestratorDebounce, func(ctx context.Context, _ []byte) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	server.Register(TaskPaymentProcess, func(context.Context, []byte) error { paid <- struct{}{}; return nil })
	if err := server.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { close(release); _ = server.Stop() }()
	client := NewClient(h.RedisAddr, harness.RedisPassword)
	defer func() { _ = client.Close() }()
	if err := client.Enqueue(t.Context(), QOrchestrator, TaskOrchestratorDebounce, map[string]any{}, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("model task not started")
	}
	if err := client.Enqueue(t.Context(), QPaymentEvents, TaskPaymentProcess, map[string]any{}, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-paid:
	case <-time.After(5 * time.Second):
		t.Fatal("payment blocked behind model work")
	}
}
