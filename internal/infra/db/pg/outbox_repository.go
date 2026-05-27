package pg

import (
	"context"
	"database/sql"
	"fmt"
)

type outboxQueries struct {
	insert                 string
	getByID                string
	listPendingOrRetryable string
}

type outboxRepository struct {
	executor QueryExecutor
	queries  outboxQueries
	label    string
}

func (r *outboxRepository) Create(ctx context.Context, event *OutboxEvent) error {
	if event == nil {
		return fmt.Errorf("%s outbox event is required", r.label)
	}
	if err := validateOutboxLifecycleState(event.LifecycleState); err != nil {
		return err
	}
	payload, err := normalizeOutboxPayload(event.Payload)
	if err != nil {
		return err
	}

	_, err = r.executor.ExecContext(
		ctx,
		r.queries.insert,
		event.EventID,
		event.AggregateType,
		event.AggregateID,
		event.EventType,
		[]byte(payload),
		string(event.LifecycleState),
		nullableTimeValue(event.Attempt.LastAttemptedAt),
		nullableTimeValue(event.Attempt.LastOutcomeAt),
		nullableStringValue(event.Attempt.LastOutcomeDetail),
	)
	if err != nil {
		return wrapTransient(err)
	}
	return nil
}

func (r *outboxRepository) GetByID(ctx context.Context, eventID string) (*OutboxEvent, error) {
	row := r.executor.QueryRowContext(ctx, r.queries.getByID, eventID)
	event, err := scanOutboxScanner(row)
	if err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("%s outbox event not found: %s", r.label, eventID)
		}
		return nil, wrapTransient(err)
	}
	return event, nil
}

func (r *outboxRepository) ListPendingOrRetryable(ctx context.Context, limit int) ([]OutboxEvent, error) {
	rows, err := r.executor.QueryContext(
		ctx,
		r.queries.listPendingOrRetryable,
		string(OutboxStatePending),
		string(OutboxStateRetryable),
		limit,
	)
	if err != nil {
		return nil, wrapTransient(err)
	}
	defer rows.Close()

	var events []OutboxEvent
	for rows.Next() {
		event, err := scanOutboxScanner(rows)
		if err != nil {
			return nil, wrapTransient(err)
		}
		events = append(events, *event)
	}
	if err := rows.Err(); err != nil {
		return nil, wrapTransient(err)
	}
	return events, nil
}

func scanOutboxScanner(scanner RowScanner) (*OutboxEvent, error) {
	var (
		event             OutboxEvent
		payload           []byte
		lifecycleState    string
		lastAttemptedAt   sql.NullTime
		lastOutcomeAt     sql.NullTime
		lastOutcomeDetail sql.NullString
	)

	err := scanner.Scan(
		&event.EventID,
		&event.AggregateType,
		&event.AggregateID,
		&event.EventType,
		&payload,
		&lifecycleState,
		&lastAttemptedAt,
		&lastOutcomeAt,
		&lastOutcomeDetail,
		&event.CreatedAt,
		&event.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}

	event.Payload, err = normalizeOutboxPayload(payload)
	if err != nil {
		return nil, err
	}
	event.LifecycleState = OutboxLifecycleState(lifecycleState)
	if err := validateOutboxLifecycleState(event.LifecycleState); err != nil {
		return nil, err
	}
	event.Attempt = buildOutboxAttemptMetadata(lastAttemptedAt, lastOutcomeAt, lastOutcomeDetail)
	return &event, nil
}
