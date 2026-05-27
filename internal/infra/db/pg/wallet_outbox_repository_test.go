package pg

import (
	"context"
	"testing"
	"time"
)

func TestWalletOutboxRepository_CreatePersistsRecord(t *testing.T) {
	t.Parallel()

	exec := newFakeOutboxExecutor()
	repo := NewWalletOutboxRepository(exec)
	event := sampleOutboxEvent(OutboxStatePending)
	event.AggregateType = "wallet"
	event.AggregateID = "wal-1"
	event.EventType = "wallet.debited"

	if err := repo.Create(context.Background(), &event); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if exec.lastQuery != WalletOutboxInsertSQL {
		t.Fatalf("unexpected query: %s", exec.lastQuery)
	}
	stored := exec.walletRecords[event.EventID]
	if stored.AggregateID != event.AggregateID {
		t.Fatalf("expected aggregate id %s, got %s", event.AggregateID, stored.AggregateID)
	}
}

func TestWalletOutboxRepository_GetByIDRoundTripsLifecycleAndAttemptMetadata(t *testing.T) {
	t.Parallel()

	exec := newFakeOutboxExecutor()
	event := sampleOutboxEvent(OutboxStateRetryable)
	event.AggregateType = "wallet"
	event.AggregateID = "wal-1"
	event.EventType = "wallet.debit.retry"
	exec.walletRecords[event.EventID] = event
	repo := NewWalletOutboxRepository(exec)

	got, err := repo.GetByID(context.Background(), event.EventID)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got.LifecycleState != OutboxStateRetryable {
		t.Fatalf("expected lifecycle state retryable, got %s", got.LifecycleState)
	}
	if got.Attempt.LastOutcomeDetail != event.Attempt.LastOutcomeDetail {
		t.Fatalf("expected outcome detail %q, got %q", event.Attempt.LastOutcomeDetail, got.Attempt.LastOutcomeDetail)
	}
}

func TestWalletOutboxRepository_ListPendingOrRetryable(t *testing.T) {
	t.Parallel()

	exec := newFakeOutboxExecutor()
	pending := sampleOutboxEvent(OutboxStatePending)
	pending.EventID = "wallet-pending"
	pending.AggregateType = "wallet"
	pending.AggregateID = "wal-1"
	pending.CreatedAt = time.Date(2026, 5, 6, 10, 0, 0, 0, time.UTC)
	retryable := sampleOutboxEvent(OutboxStateRetryable)
	retryable.EventID = "wallet-retryable"
	retryable.AggregateType = "wallet"
	retryable.AggregateID = "wal-2"
	retryable.CreatedAt = time.Date(2026, 5, 6, 11, 0, 0, 0, time.UTC)
	failed := sampleOutboxEvent(OutboxStateFailed)
	failed.EventID = "wallet-failed"
	failed.AggregateType = "wallet"
	failed.AggregateID = "wal-3"
	failed.CreatedAt = time.Date(2026, 5, 6, 9, 0, 0, 0, time.UTC)
	exec.walletRecords[pending.EventID] = pending
	exec.walletRecords[retryable.EventID] = retryable
	exec.walletRecords[failed.EventID] = failed
	repo := NewWalletOutboxRepository(exec)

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
