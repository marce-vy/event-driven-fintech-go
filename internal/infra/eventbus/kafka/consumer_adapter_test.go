package kafka

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
)

func TestGroupRunnerHandleRecord_CommitsOnSuccess(t *testing.T) {
	client := &fakeConsumerClient{}
	called := false
	runner := &groupRunner{
		groupID: "payments-cg",
		client:  client,
		log:     &testLogger{},
		registry: newRegistry([]HandlerSpec{
			{
				Name:      "PaymentRequested",
				Topic:     "payments.commands",
				EventType: "PaymentRequested",
				Handler: func(ctx context.Context, payload []byte) error {
					called = true
					if got := message.Header(ctx, "consumer_group"); got != "payments-cg" {
						t.Fatalf("expected consumer_group payments-cg, got %q", got)
					}
					return nil
				},
			},
		}),
		wg:            &sync.WaitGroup{},
		commitTimeout: time.Second,
	}

	runner.handleRecord(context.Background(), &kafkaRecord{
		Topic:  "payments.commands",
		Key:    []byte("pay-123"),
		Value:  []byte(`{"type":"PaymentRequested"}`),
		Offset: 10,
		Headers: []kafkaHeader{
			{Key: "event_type", Value: []byte("PaymentRequested")},
			{Key: "message_id", Value: []byte("msg-1")},
		},
	})

	if !called {
		t.Fatal("expected handler to be called")
	}
	if client.commitCalls != 1 {
		t.Fatalf("expected one commit, got %d", client.commitCalls)
	}
}

func TestGroupRunnerHandleRecord_DoesNotCommitOnHandlerError(t *testing.T) {
	client := &fakeConsumerClient{}
	runner := &groupRunner{
		groupID: "payments-cg",
		client:  client,
		log:     &testLogger{},
		registry: newRegistry([]HandlerSpec{
			{
				Name:      "PaymentRequested",
				Topic:     "payments.commands",
				EventType: "PaymentRequested",
				Handler: func(context.Context, []byte) error {
					return errors.New("boom")
				},
			},
		}),
		wg:            &sync.WaitGroup{},
		commitTimeout: time.Second,
	}

	runner.handleRecord(context.Background(), &kafkaRecord{
		Topic:  "payments.commands",
		Value:  []byte(`{"type":"PaymentRequested"}`),
		Offset: 10,
		Headers: []kafkaHeader{
			{Key: "event_type", Value: []byte("PaymentRequested")},
		},
	})

	if client.commitCalls != 0 {
		t.Fatalf("expected zero commits, got %d", client.commitCalls)
	}
}

func TestGroupRunnerHandleRecord_CommitsIgnoredWhenNoHandler(t *testing.T) {
	client := &fakeConsumerClient{}
	runner := &groupRunner{
		groupID:       "payments-cg",
		client:        client,
		log:           &testLogger{},
		registry:      newRegistry(nil),
		wg:            &sync.WaitGroup{},
		commitTimeout: time.Second,
	}

	runner.handleRecord(context.Background(), &kafkaRecord{
		Topic:  "payments.commands",
		Value:  []byte(`{"type":"Unknown"}`),
		Offset: 10,
		Headers: []kafkaHeader{
			{Key: "event_type", Value: []byte("Unknown")},
		},
	})

	if client.commitCalls != 1 {
		t.Fatalf("expected one commit for ignored record, got %d", client.commitCalls)
	}
}

type fakeConsumerClient struct {
	commitCalls int
	commitErr   error
}

func (f *fakeConsumerClient) PollFetches(ctx context.Context) consumerFetches {
	return fakeFetches{}
}

func (f *fakeConsumerClient) CommitRecords(ctx context.Context, records ...*kafkaRecord) error {
	f.commitCalls++
	return f.commitErr
}

func (f *fakeConsumerClient) Close() {}

type fakeFetches struct{}

func (fakeFetches) Errors() []fetchError {
	return nil
}

func (fakeFetches) EachRecord(func(*kafkaRecord)) {}
