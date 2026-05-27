package pg

import (
	"context"
	"testing"
	"time"
)

func TestPaymentOutboxRepository_CreatePersistsRecord(t *testing.T) {
	t.Parallel()

	exec := newFakeOutboxExecutor()
	repo := NewPaymentOutboxRepository(exec)
	event := sampleOutboxEvent(OutboxStatePending)

	if err := repo.Create(context.Background(), &event); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if exec.lastQuery != PaymentOutboxInsertSQL {
		t.Fatalf("unexpected query: %s", exec.lastQuery)
	}
	stored := exec.paymentRecords[event.EventID]
	if stored.AggregateID != event.AggregateID {
		t.Fatalf("expected aggregate id %s, got %s", event.AggregateID, stored.AggregateID)
	}
	if string(stored.Payload) != string(event.Payload) {
		t.Fatalf("expected payload %s, got %s", string(event.Payload), string(stored.Payload))
	}
}

func TestPaymentOutboxRepository_GetByIDRoundTripsLifecycleAndAttemptMetadata(t *testing.T) {
	t.Parallel()

	exec := newFakeOutboxExecutor()
	event := sampleOutboxEvent(OutboxStateFailed)
	exec.paymentRecords[event.EventID] = event
	repo := NewPaymentOutboxRepository(exec)

	got, err := repo.GetByID(context.Background(), event.EventID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.LifecycleState != OutboxStateFailed {
		t.Fatalf("expected lifecycle state failed, got %s", got.LifecycleState)
	}
	if got.Attempt.LastOutcomeDetail != event.Attempt.LastOutcomeDetail {
		t.Fatalf("expected outcome detail %q, got %q", event.Attempt.LastOutcomeDetail, got.Attempt.LastOutcomeDetail)
	}
	if got.Attempt.LastAttemptedAt == nil || !got.Attempt.LastAttemptedAt.Equal(*event.Attempt.LastAttemptedAt) {
		t.Fatalf("unexpected last attempted at: %+v", got.Attempt.LastAttemptedAt)
	}
}

func TestPaymentOutboxRepository_ListPendingOrRetryable(t *testing.T) {
	t.Parallel()

	exec := newFakeOutboxExecutor()
	pending := sampleOutboxEvent(OutboxStatePending)
	pending.EventID = "evt-pending"
	pending.CreatedAt = time.Date(2026, 5, 6, 10, 0, 0, 0, time.UTC)
	retryable := sampleOutboxEvent(OutboxStateRetryable)
	retryable.EventID = "evt-retryable"
	retryable.CreatedAt = time.Date(2026, 5, 6, 11, 0, 0, 0, time.UTC)
	published := sampleOutboxEvent(OutboxStatePublished)
	published.EventID = "evt-published"
	published.CreatedAt = time.Date(2026, 5, 6, 9, 0, 0, 0, time.UTC)
	exec.paymentRecords[pending.EventID] = pending
	exec.paymentRecords[retryable.EventID] = retryable
	exec.paymentRecords[published.EventID] = published
	repo := NewPaymentOutboxRepository(exec)

	events, err := repo.ListPendingOrRetryable(context.Background(), 10)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 discoverable events, got %d", len(events))
	}
	if events[0].EventID != pending.EventID || events[1].EventID != retryable.EventID {
		t.Fatalf("unexpected event order: %+v", events)
	}
	if exec.lastQuery != PaymentOutboxListPendingOrRetryableSQL {
		t.Fatalf("unexpected query: %s", exec.lastQuery)
	}
}
