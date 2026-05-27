package messaging

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
)

type capturePublisher struct {
	ctx   context.Context
	topic string
	event []byte
	err   error
}

func (p *capturePublisher) Publish(ctx context.Context, topic string, event []byte) error {
	p.ctx = ctx
	p.topic = topic
	p.event = event
	return p.err
}

func TestMessagePublisher_PassesHeadersThroughContext(t *testing.T) {
	raw := &capturePublisher{}
	pub := NewMessagePublisherWithLogger(raw, &captureLogger{})

	payload := struct {
		Foo string `json:"foo"`
	}{
		Foo: "bar",
	}

	msg, err := message.New("payments.commands", "key", payload,
		message.WithType("TestType"),
		message.WithVersion("v1"),
		message.WithCorrelationID("corr-123"),
	)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if err := pub.Publish(context.Background(), msg); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if message.Header(raw.ctx, "message_id") == "" {
		t.Fatal("expected message_id header in context")
	}
	if got := message.Header(raw.ctx, "correlation_id"); got != "corr-123" {
		t.Fatalf("expected correlation_id corr-123, got %q", got)
	}
	if got := raw.topic; got != "payments.commands" {
		t.Fatalf("expected topic payments.commands, got %q", got)
	}
	if len(raw.event) == 0 {
		t.Fatal("expected non-empty payload")
	}
}

func TestMessagePublisher_LogsStructuredSuccess(t *testing.T) {
	raw := &capturePublisher{}
	logger := &captureLogger{}
	pub := NewMessagePublisherWithLogger(raw, logger)

	msg, err := message.New("payments.commands", "pay-123", map[string]string{"foo": "bar"},
		message.WithType("PaymentRequested"),
		message.WithVersion("v1"),
		message.WithCorrelationID("corr-123"),
		message.WithMessageID("msg-123"),
	)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if err := pub.Publish(context.Background(), msg); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	logs := logger.buf.String()
	expected := []string{
		"event=message_publish",
		"topic=\"payments.commands\"",
		"key=\"pay-123\"",
		"type=\"PaymentRequested\"",
		"version=\"v1\"",
		"message_id=\"msg-123\"",
		"correlation_id=\"corr-123\"",
		"status=\"success\"",
		"duration_ms=",
	}
	for _, want := range expected {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected logs to contain %q, got: %s", want, logs)
		}
	}
}

func TestMessagePublisher_LogsStructuredFailure(t *testing.T) {
	raw := &capturePublisher{err: errors.New("bus down")}
	logger := &captureLogger{}
	pub := NewMessagePublisherWithLogger(raw, logger)

	msg, err := message.New("payments.commands", "pay-123", map[string]string{"foo": "bar"},
		message.WithType("PaymentRequested"),
		message.WithVersion("v1"),
		message.WithCorrelationID("corr-123"),
		message.WithMessageID("msg-123"),
	)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	err = pub.Publish(context.Background(), msg)
	if err == nil {
		t.Fatal("expected publish error")
	}

	logs := logger.buf.String()
	expected := []string{
		"event=message_publish",
		"status=\"fail\"",
		"error=\"bus down\"",
		"topic=\"payments.commands\"",
		"key=\"pay-123\"",
		"type=\"PaymentRequested\"",
		"version=\"v1\"",
		"message_id=\"msg-123\"",
		"correlation_id=\"corr-123\"",
		"duration_ms=",
	}
	for _, want := range expected {
		if !strings.Contains(logs, want) {
			t.Fatalf("expected logs to contain %q, got: %s", want, logs)
		}
	}
}

type captureLogger struct {
	buf bytes.Buffer
}

func (l *captureLogger) Printf(format string, v ...any) {
	_, _ = l.buf.WriteString(strings.TrimSpace(fmt.Sprintf(format, v...)) + "\n")
}
