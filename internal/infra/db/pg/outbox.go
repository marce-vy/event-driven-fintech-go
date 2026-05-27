package pg

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type OutboxLifecycleState string

const (
	OutboxStatePending   OutboxLifecycleState = "pending"
	OutboxStatePublished OutboxLifecycleState = "published"
	OutboxStateFailed    OutboxLifecycleState = "failed"
	OutboxStateRetryable OutboxLifecycleState = "retryable"
)

type OutboxAttemptMetadata struct {
	LastAttemptedAt   *time.Time
	LastOutcomeAt     *time.Time
	LastOutcomeDetail string
}

type OutboxEvent struct {
	EventID        string
	AggregateType  string
	AggregateID    string
	EventType      string
	Payload        json.RawMessage
	LifecycleState OutboxLifecycleState
	Attempt        OutboxAttemptMetadata
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

func validateOutboxLifecycleState(state OutboxLifecycleState) error {
	switch state {
	case OutboxStatePending, OutboxStatePublished, OutboxStateFailed, OutboxStateRetryable:
		return nil
	default:
		return fmt.Errorf("invalid outbox lifecycle state: %q", state)
	}
}

func normalizeOutboxPayload(payload json.RawMessage) (json.RawMessage, error) {
	if len(payload) == 0 {
		return nil, errors.New("outbox payload is required")
	}
	if !json.Valid(payload) {
		return nil, errors.New("outbox payload must be valid JSON")
	}
	cloned := append(json.RawMessage(nil), payload...)
	return cloned, nil
}

func nullableTimeValue(ts *time.Time) any {
	if ts == nil {
		return nil
	}
	return *ts
}

func nullableStringValue(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func buildOutboxAttemptMetadata(lastAttemptedAt, lastOutcomeAt sql.NullTime, lastOutcomeDetail sql.NullString) OutboxAttemptMetadata {
	meta := OutboxAttemptMetadata{
		LastOutcomeDetail: lastOutcomeDetail.String,
	}
	if lastAttemptedAt.Valid {
		ts := lastAttemptedAt.Time
		meta.LastAttemptedAt = &ts
	}
	if lastOutcomeAt.Valid {
		ts := lastOutcomeAt.Time
		meta.LastOutcomeAt = &ts
	}
	return meta
}
