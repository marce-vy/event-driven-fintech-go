package wrapper

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
)

type testLogger struct {
	buf bytes.Buffer
}

func (l *testLogger) Printf(format string, v ...any) {
	_, _ = l.buf.WriteString(strings.TrimSpace(fmt.Sprintf(format, v...)) + "\n")
}

func TestWrapHandler_PropagatesErrorAndWaitGroup(t *testing.T) {
	var wg sync.WaitGroup
	logger := &testLogger{}

	handlerErr := errors.New("boom")
	wrapped := WrapHandler("Test", "topic.test", &wg, logger, func(ctx context.Context, b []byte) error {
		return handlerErr
	})

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	err := wrapped(context.Background(), []byte(`{}`))
	if !errors.Is(err, handlerErr) {
		t.Fatalf("expected handler error propagated, got %v", err)
	}

	select {
	case <-done:
	case <-time.After(50 * time.Millisecond):
		t.Fatalf("waitgroup was not decremented")
	}
}

func TestWrapHandler_RespectsCanceledContext(t *testing.T) {
	var wg sync.WaitGroup
	logger := &testLogger{}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	wrapped := WrapHandler("Canceled", "topic.test", &wg, logger, func(ctx context.Context, b []byte) error {
		t.Fatal("handler should not be called on canceled context")
		return nil
	})

	err := wrapped(ctx, []byte(`{}`))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestWaitForHandlers_TimesOut(t *testing.T) {
	var wg sync.WaitGroup
	logger := &testLogger{}
	wg.Add(1) // never done

	err := WaitForHandlers(context.Background(), &wg, 10*time.Millisecond, logger)
	if !errors.Is(err, ErrWaitTimeout) {
		t.Fatalf("expected ErrWaitTimeout, got %v", err)
	}
}

func TestWaitForHandlers_Completes(t *testing.T) {
	var wg sync.WaitGroup
	logger := &testLogger{}
	wg.Add(1)

	go func() {
		time.Sleep(5 * time.Millisecond)
		wg.Done()
	}()

	err := WaitForHandlers(context.Background(), &wg, 100*time.Millisecond, logger)
	if err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}

func TestWrapHandler_LogsKafkaReadyFieldsAndPoisonStatus(t *testing.T) {
	var wg sync.WaitGroup
	logger := &testLogger{}
	ctx := message.WithHeaders(context.Background(), map[string]string{
		"type":           "PaymentRequested",
		"version":        "v1",
		"message_id":     "msg-123",
		"correlation_id": "corr-123",
		"key":            "pay-123",
	})

	wrapped := WrapHandler("PaymentsHandler", "payments.commands", &wg, logger, func(ctx context.Context, b []byte) error {
		return errtax.Poison(errors.New("bad payload"))
	})

	err := wrapped(ctx, []byte(`{}`))
	if err == nil {
		t.Fatal("expected error")
	}

	logs := logger.buf.String()
	expected := []string{
		"consumer_group=\"\"",
		"handler=\"PaymentsHandler\"",
		"topic=\"payments.commands\"",
		"partition=\"\"",
		"offset=\"\"",
		"key=\"pay-123\"",
		"type=\"PaymentRequested\"",
		"version=\"v1\"",
		"message_id=\"msg-123\"",
		"correlation_id=\"corr-123\"",
		"status=\"poison\"",
		"error_kind=\"poison\"",
		"error=\"bad payload\"",
	}
	for _, want := range expected {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected logs to contain %q, got: %s", want, logs)
		}
	}
}

func TestWrapHandler_LogsIgnoredStatus(t *testing.T) {
	var wg sync.WaitGroup
	logger := &testLogger{}
	ctx := message.WithHeaders(context.Background(), map[string]string{
		"type": "WalletEvent",
	})

	wrapped := WrapHandler("WalletEventsHandler", "wallet.events", &wg, logger, func(ctx context.Context, b []byte) error {
		_ = message.SetHeader(ctx, "consume_status", "ignored")
		return nil
	})

	if err := wrapped(ctx, []byte(`{}`)); err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}

	logs := logger.buf.String()
	if !strings.Contains(logs, "status=\"ignored\"") {
		t.Fatalf("expected ignored status in logs, got: %s", logs)
	}
}
