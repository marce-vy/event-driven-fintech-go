package message

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestNew_GeneratesHeadersAndDefaults(t *testing.T) {
	payload := struct {
		Foo string `json:"foo"`
	}{
		Foo: "bar",
	}

	msg, err := New("topic", "key", payload,
		WithType("TestType"),
		WithVersion("v1"),
	)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if msg.Headers["type"] != "TestType" {
		t.Fatalf("expected type header to be TestType, got %q", msg.Headers["type"])
	}
	if msg.Headers["event_type"] != "TestType" {
		t.Fatalf("expected event_type header to be TestType, got %q", msg.Headers["event_type"])
	}
	if msg.Headers["version"] != "v1" {
		t.Fatalf("expected version header to be v1, got %q", msg.Headers["version"])
	}
	if msg.Headers["event_version"] != "v1" {
		t.Fatalf("expected event_version header to be v1, got %q", msg.Headers["event_version"])
	}
	if msg.Headers["message_id"] == "" {
		t.Fatal("expected message_id to be set")
	}
	if msg.Headers["correlation_id"] != msg.Headers["message_id"] {
		t.Fatalf("expected correlation_id to default to message_id, got %q", msg.Headers["correlation_id"])
	}
	if msg.Headers["causation_id"] != msg.Headers["correlation_id"] {
		t.Fatalf("expected causation_id to default to correlation_id, got %q", msg.Headers["causation_id"])
	}
	if msg.Headers["aggregate_id"] != "key" {
		t.Fatalf("expected aggregate_id to default to key, got %q", msg.Headers["aggregate_id"])
	}
	if msg.Headers["producer"] != "unknown" {
		t.Fatalf("expected producer default unknown, got %q", msg.Headers["producer"])
	}
	if msg.Headers["occurred_at"] == "" {
		t.Fatal("expected occurred_at to be set")
	}

	occurredAt, err := time.Parse(time.RFC3339Nano, msg.Headers["occurred_at"])
	if err != nil {
		t.Fatalf("expected occurred_at to be RFC3339Nano, got err: %v", err)
	}
	if occurredAt.Location() != time.UTC {
		t.Fatalf("expected occurred_at in UTC, got %v", occurredAt.Location())
	}
}

func TestNew_RespectsProvidedMetadata(t *testing.T) {
	payload := struct {
		Foo string `json:"foo"`
	}{
		Foo: "bar",
	}

	msg, err := New("topic", "key", payload,
		WithType("CustomType"),
		WithVersion("v2"),
		WithCorrelationID("corr-123"),
		WithCausationID("cause-123"),
		WithAggregateID("agg-123"),
		WithProducer("payments-service"),
	)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if msg.Headers["type"] != "CustomType" {
		t.Fatalf("expected type header to be CustomType, got %q", msg.Headers["type"])
	}
	if msg.Headers["version"] != "v2" {
		t.Fatalf("expected version header to be v2, got %q", msg.Headers["version"])
	}
	if msg.Headers["correlation_id"] != "corr-123" {
		t.Fatalf("expected correlation_id to be corr-123, got %q", msg.Headers["correlation_id"])
	}
	if msg.Headers["causation_id"] != "cause-123" {
		t.Fatalf("expected causation_id to be cause-123, got %q", msg.Headers["causation_id"])
	}
	if msg.Headers["aggregate_id"] != "agg-123" {
		t.Fatalf("expected aggregate_id to be agg-123, got %q", msg.Headers["aggregate_id"])
	}
	if msg.Headers["producer"] != "payments-service" {
		t.Fatalf("expected producer to be payments-service, got %q", msg.Headers["producer"])
	}
}

func TestNew_DoesNotInjectMessageIDIntoPayload(t *testing.T) {
	payload := struct {
		MessageID string `json:"message_id,omitempty"`
		Foo       string `json:"foo"`
	}{
		Foo: "bar",
	}

	msg, err := New("topic", "key", &payload,
		WithType("TestType"),
		WithVersion("v1"),
	)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(msg.Value, &decoded); err != nil {
		t.Fatalf("expected message value to be valid JSON, got %v", err)
	}
	if _, ok := decoded["message_id"]; ok {
		t.Fatalf("expected message payload to omit message_id, got %v", decoded["message_id"])
	}
}

func TestNew_ErrorsWhenRequiredMetadataMissing(t *testing.T) {
	payload := struct {
		Foo string `json:"foo"`
	}{
		Foo: "bar",
	}

	_, err := New("topic", "key", payload, WithVersion("v1"))
	if err == nil {
		t.Fatal("expected error when type is missing")
	}
	if !errors.Is(err, ErrMissingType) {
		t.Fatalf("expected ErrMissingType, got %v", err)
	}

	_, err = New("topic", "key", payload, WithType("TestType"))
	if err == nil {
		t.Fatal("expected error when version is missing")
	}
	if !errors.Is(err, ErrMissingVersion) {
		t.Fatalf("expected ErrMissingVersion, got %v", err)
	}
}

func TestHeaderHelpers_RoundTrip(t *testing.T) {
	ctx := WithHeaders(context.Background(), map[string]string{
		"message_id": "msg_123",
		"type":       "TestType",
	})

	if got := Header(ctx, "message_id"); got != "msg_123" {
		t.Fatalf("expected message_id msg_123, got %q", got)
	}
	if got := Header(ctx, "type"); got != "TestType" {
		t.Fatalf("expected type TestType, got %q", got)
	}

	headers := HeadersFromContext(ctx)
	if headers["message_id"] != "msg_123" {
		t.Fatalf("expected headers message_id msg_123, got %q", headers["message_id"])
	}
}

func TestWithHeaders_MergesExistingHeaders(t *testing.T) {
	base := WithHeaders(context.Background(), map[string]string{
		"message_id": "msg_123",
		"type":       "TestType",
	})

	ctx := WithHeaders(base, map[string]string{
		"consumer_group": "payments-cg",
	})

	if got := Header(ctx, "message_id"); got != "msg_123" {
		t.Fatalf("expected message_id msg_123, got %q", got)
	}
	if got := Header(ctx, "type"); got != "TestType" {
		t.Fatalf("expected type TestType, got %q", got)
	}
	if got := Header(ctx, "consumer_group"); got != "payments-cg" {
		t.Fatalf("expected consumer_group payments-cg, got %q", got)
	}
}

func TestSetHeader_UpdatesExistingHeaderMap(t *testing.T) {
	ctx := WithHeaders(context.Background(), map[string]string{
		"message_id": "msg_123",
	})

	ok := SetHeader(ctx, "consume_status", "ignored")
	if !ok {
		t.Fatal("expected SetHeader to return true")
	}
	if got := Header(ctx, "consume_status"); got != "ignored" {
		t.Fatalf("expected consume_status ignored, got %q", got)
	}
}
