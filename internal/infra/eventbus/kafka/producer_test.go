package kafka

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
)

func TestProducerBuildRecord_PreservesTopicKeyHeadersAndValue(t *testing.T) {
	p := &Producer{name: "payments-service"}
	msg := message.Message{
		Topic: "payments.commands",
		Key:   "pay-123",
		Value: []byte(`{"type":"PaymentRequested"}`),
		Headers: map[string]string{
			"event_type":    "PaymentRequested",
			"event_version": "v1",
			"message_id":    "msg-1",
		},
	}

	record := p.buildRecord(msg)

	if record.Topic != "payments.commands" {
		t.Fatalf("expected topic payments.commands, got %q", record.Topic)
	}
	if string(record.Key) != "pay-123" {
		t.Fatalf("expected key pay-123, got %q", string(record.Key))
	}
	if string(record.Value) != string(msg.Value) {
		t.Fatalf("expected value %q, got %q", string(msg.Value), string(record.Value))
	}

	headers := map[string]string{}
	for _, h := range record.Headers {
		headers[h.Key] = string(h.Value)
	}

	if headers["event_type"] != "PaymentRequested" {
		t.Fatalf("expected event_type header, got %q", headers["event_type"])
	}
	if headers["message_id"] != "msg-1" {
		t.Fatalf("expected message_id header, got %q", headers["message_id"])
	}
	if headers["producer"] != "payments-service" {
		t.Fatalf("expected producer header payments-service, got %q", headers["producer"])
	}
}

func TestProducerPublish_UsesClientAndLogsSuccess(t *testing.T) {
	client := &fakeProducerClient{}
	logger := &testLogger{}
	p := &Producer{
		client: client,
		logger: logger,
		name:   "payments-service",
	}

	msg := message.Message{
		Topic: "payments.commands",
		Key:   "pay-123",
		Value: []byte(`{"type":"PaymentRequested"}`),
		Headers: map[string]string{
			"event_type":     "PaymentRequested",
			"event_version":  "v1",
			"message_id":     "msg-1",
			"correlation_id": "corr-1",
		},
	}

	if err := p.Publish(context.Background(), msg); err != nil {
		t.Fatalf("expected no error, got %v", err)
	}
	if client.lastRecord == nil {
		t.Fatal("expected client to receive a record")
	}
	if client.lastRecord.Topic != "payments.commands" {
		t.Fatalf("expected topic payments.commands, got %q", client.lastRecord.Topic)
	}
	if !strings.Contains(logger.buf.String(), `status="success"`) {
		t.Fatalf("expected success log, got %s", logger.buf.String())
	}
}

func TestProducerPublish_PropagatesClientError(t *testing.T) {
	client := &fakeProducerClient{err: errors.New("produce failed")}
	logger := &testLogger{}
	p := &Producer{
		client: client,
		logger: logger,
		name:   "payments-service",
	}

	msg := message.Message{
		Topic: "payments.commands",
		Key:   "pay-123",
		Value: []byte(`{"type":"PaymentRequested"}`),
		Headers: map[string]string{
			"event_type":     "PaymentRequested",
			"event_version":  "v1",
			"message_id":     "msg-1",
			"correlation_id": "corr-1",
		},
	}

	err := p.Publish(context.Background(), msg)
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(logger.buf.String(), `status="fail"`) {
		t.Fatalf("expected fail log, got %s", logger.buf.String())
	}
}

type fakeProducerClient struct {
	lastRecord *kafkaRecord
	err        error
}

func (f *fakeProducerClient) Produce(ctx context.Context, record *kafkaRecord, promise func(*kafkaRecord, error)) {
	f.lastRecord = record
	promise(record, f.err)
}

func (f *fakeProducerClient) Close() {}

type testLogger struct {
	buf bytes.Buffer
}

func (l *testLogger) Printf(format string, v ...any) {
	_, _ = l.buf.WriteString(strings.TrimSpace(fmt.Sprintf(format, v...)) + "\n")
}
