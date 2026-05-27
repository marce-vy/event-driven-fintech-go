package pg

import (
	"context"
	"testing"
	"time"
)

func TestGatewayOutboxRepository_CreatePersistsRecord(t *testing.T) {
	t.Parallel()

	exec := newFakeOutboxExecutor()
	repo := NewGatewayOutboxRepository(exec)
	event := sampleOutboxEvent(OutboxStatePending)
	event.AggregateType = "gateway"
	event.AggregateID = "charge-1"
	event.EventType = "gateway.charge.requested"

	if err := repo.Create(context.Background(), &event); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if exec.lastQuery != GatewayOutboxInsertSQL {
		t.Fatalf("unexpected query: %s", exec.lastQuery)
	}
}

func TestGatewayOutboxRepository_GetByIDRoundTripsLifecycleAndAttemptMetadata(t *testing.T) {
	t.Parallel()

	exec := newFakeOutboxExecutor()
	event := sampleOutboxEvent(OutboxStatePublished)
	event.AggregateType = "gateway"
	event.AggregateID = "charge-1"
	event.EventType = "gateway.charge.succeeded"
	exec.gatewayRecords[event.EventID] = event
	repo := NewGatewayOutboxRepository(exec)

	got, err := repo.GetByID(context.Background(), event.EventID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.LifecycleState != OutboxStatePublished {
		t.Fatalf("expected lifecycle state published, got %s", got.LifecycleState)
	}
	if got.Attempt.LastOutcomeDetail != event.Attempt.LastOutcomeDetail {
		t.Fatalf("expected outcome detail %q, got %q", event.Attempt.LastOutcomeDetail, got.Attempt.LastOutcomeDetail)
	}
}

func TestGatewayOutboxRepository_ListPendingOrRetryable(t *testing.T) {
	t.Parallel()

	exec := newFakeOutboxExecutor()
	pending := sampleOutboxEvent(OutboxStatePending)
	pending.EventID = "gateway-pending"
	pending.AggregateType = "gateway"
	pending.AggregateID = "charge-1"
	pending.CreatedAt = time.Date(2026, 5, 6, 10, 0, 0, 0, time.UTC)
	retryable := sampleOutboxEvent(OutboxStateRetryable)
	retryable.EventID = "gateway-retryable"
	retryable.AggregateType = "gateway"
	retryable.AggregateID = "charge-2"
	retryable.CreatedAt = time.Date(2026, 5, 6, 11, 0, 0, 0, time.UTC)
	published := sampleOutboxEvent(OutboxStatePublished)
	published.EventID = "gateway-published"
	published.AggregateType = "gateway"
	published.AggregateID = "charge-3"
	published.CreatedAt = time.Date(2026, 5, 6, 9, 0, 0, 0, time.UTC)
	exec.gatewayRecords[pending.EventID] = pending
	exec.gatewayRecords[retryable.EventID] = retryable
	exec.gatewayRecords[published.EventID] = published
	repo := NewGatewayOutboxRepository(exec)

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
}
