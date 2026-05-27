package pg

import (
	"database/sql"
	"encoding/json"
	"testing"
	"time"
)

func TestValidateOutboxLifecycleState(t *testing.T) {
	t.Parallel()

	validStates := []OutboxLifecycleState{
		OutboxStatePending,
		OutboxStatePublished,
		OutboxStateFailed,
		OutboxStateRetryable,
	}
	for _, state := range validStates {
		if err := validateOutboxLifecycleState(state); err != nil {
			t.Fatalf("expected state %q to be valid: %v", state, err)
		}
	}

	if err := validateOutboxLifecycleState("unknown"); err == nil {
		t.Fatal("expected invalid lifecycle state error")
	}
}

func TestNormalizeOutboxPayloadClonesValidJSON(t *testing.T) {
	t.Parallel()

	payload := json.RawMessage(`{"hello":"world"}`)
	normalized, err := normalizeOutboxPayload(payload)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	payload[0] = '['
	if string(normalized) != `{"hello":"world"}` {
		t.Fatalf("expected cloned payload, got %s", string(normalized))
	}
}

func TestNormalizeOutboxPayloadRejectsInvalidJSON(t *testing.T) {
	t.Parallel()

	if _, err := normalizeOutboxPayload(json.RawMessage(`{broken`)); err == nil {
		t.Fatal("expected invalid JSON error")
	}
	if _, err := normalizeOutboxPayload(nil); err == nil {
		t.Fatal("expected nil payload error")
	}
}

func TestBuildOutboxAttemptMetadata(t *testing.T) {
	t.Parallel()

	attemptedAt := time.Date(2026, 5, 6, 10, 0, 0, 0, time.UTC)
	outcomeAt := attemptedAt.Add(time.Minute)
	meta := buildOutboxAttemptMetadata(
		sql.NullTime{Time: attemptedAt, Valid: true},
		sql.NullTime{Time: outcomeAt, Valid: true},
		sql.NullString{String: "timeout", Valid: true},
	)
	if meta.LastAttemptedAt == nil || !meta.LastAttemptedAt.Equal(attemptedAt) {
		t.Fatalf("unexpected attemptedAt: %+v", meta.LastAttemptedAt)
	}
	if meta.LastOutcomeAt == nil || !meta.LastOutcomeAt.Equal(outcomeAt) {
		t.Fatalf("unexpected outcomeAt: %+v", meta.LastOutcomeAt)
	}
	if meta.LastOutcomeDetail != "timeout" {
		t.Fatalf("unexpected outcome detail: %q", meta.LastOutcomeDetail)
	}
}
