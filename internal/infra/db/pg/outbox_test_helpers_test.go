package pg

import (
	"context"
	"database/sql"
	"errors"
	"sort"
	"time"
)

type fakeOutboxRow struct {
	values []any
	err    error
}

func (f *fakeOutboxRow) Scan(dest ...any) error {
	if f.err != nil {
		return f.err
	}
	for i, v := range f.values {
		switch d := dest[i].(type) {
		case *string:
			*d = v.(string)
		case *[]byte:
			*d = append((*d)[:0], v.([]byte)...)
		case *sql.NullTime:
			if v == nil {
				*d = sql.NullTime{}
				continue
			}
			*d = sql.NullTime{Time: v.(time.Time), Valid: true}
		case *sql.NullString:
			if v == nil {
				*d = sql.NullString{}
				continue
			}
			*d = sql.NullString{String: v.(string), Valid: true}
		case *time.Time:
			*d = v.(time.Time)
		default:
			return errors.New("unexpected scan dest type")
		}
	}
	return nil
}

type fakeOutboxRows struct {
	rows [][]any
	idx  int
	err  error
}

func (f *fakeOutboxRows) Next() bool {
	if f.err != nil {
		return false
	}
	if f.idx >= len(f.rows) {
		return false
	}
	f.idx++
	return true
}

func (f *fakeOutboxRows) Scan(dest ...any) error {
	if f.idx == 0 || f.idx > len(f.rows) {
		return errors.New("scan called without next")
	}
	return (&fakeOutboxRow{values: f.rows[f.idx-1]}).Scan(dest...)
}

func (f *fakeOutboxRows) Close() error { return nil }
func (f *fakeOutboxRows) Err() error   { return f.err }

type fakeOutboxExecutor struct {
	result   sql.Result
	execErr  error
	queryErr error

	lastQuery string
	lastArgs  []any

	paymentRecords map[string]OutboxEvent
	walletRecords  map[string]OutboxEvent
	gatewayRecords map[string]OutboxEvent
}

func newFakeOutboxExecutor() *fakeOutboxExecutor {
	return &fakeOutboxExecutor{
		result:         &fakeResult{affected: 1},
		paymentRecords: make(map[string]OutboxEvent),
		walletRecords:  make(map[string]OutboxEvent),
		gatewayRecords: make(map[string]OutboxEvent),
	}
}

func (f *fakeOutboxExecutor) QueryRowContext(_ context.Context, query string, args ...any) RowScanner {
	f.lastQuery = query
	f.lastArgs = args
	if f.queryErr != nil {
		return &fakeOutboxRow{err: f.queryErr}
	}

	store := f.storeForQuery(query)
	if store == nil {
		return &fakeOutboxRow{err: errors.New("query not supported")}
	}

	eventID := args[0].(string)
	record, ok := store[eventID]
	if !ok {
		return &fakeOutboxRow{err: sql.ErrNoRows}
	}
	return &fakeOutboxRow{values: outboxValues(record)}
}

func (f *fakeOutboxExecutor) QueryContext(_ context.Context, query string, args ...any) (RowsScanner, error) {
	f.lastQuery = query
	f.lastArgs = args
	if f.queryErr != nil {
		return nil, f.queryErr
	}
	store := f.storeForQuery(query)
	if store == nil {
		return nil, errors.New("query not supported")
	}

	var records []OutboxEvent
	for _, record := range store {
		if record.LifecycleState == OutboxStatePending || record.LifecycleState == OutboxStateRetryable {
			records = append(records, record)
		}
	}
	sort.Slice(records, func(i, j int) bool {
		return records[i].CreatedAt.Before(records[j].CreatedAt)
	})
	limit := args[2].(int)
	if limit < len(records) {
		records = records[:limit]
	}

	rows := make([][]any, 0, len(records))
	for _, record := range records {
		rows = append(rows, outboxValues(record))
	}
	return &fakeOutboxRows{rows: rows}, nil
}

func (f *fakeOutboxExecutor) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	f.lastQuery = query
	f.lastArgs = args
	if f.execErr != nil {
		return nil, f.execErr
	}
	store := f.storeForInsertQuery(query)
	if store == nil {
		return nil, errors.New("exec not supported")
	}

	record := OutboxEvent{
		EventID:        args[0].(string),
		AggregateType:  args[1].(string),
		AggregateID:    args[2].(string),
		EventType:      args[3].(string),
		Payload:        append([]byte(nil), args[4].([]byte)...),
		LifecycleState: OutboxLifecycleState(args[5].(string)),
		CreatedAt:      time.Now().UTC(),
		UpdatedAt:      time.Now().UTC(),
	}
	if ts, ok := args[6].(time.Time); ok {
		record.Attempt.LastAttemptedAt = &ts
	}
	if ts, ok := args[7].(time.Time); ok {
		record.Attempt.LastOutcomeAt = &ts
	}
	if detail, ok := args[8].(string); ok {
		record.Attempt.LastOutcomeDetail = detail
	}
	store[record.EventID] = record
	return f.result, nil
}

func (f *fakeOutboxExecutor) WithTx(_ *sql.Tx) QueryExecutor { return f }

func (f *fakeOutboxExecutor) storeForInsertQuery(query string) map[string]OutboxEvent {
	switch query {
	case PaymentOutboxInsertSQL:
		return f.paymentRecords
	case WalletOutboxInsertSQL:
		return f.walletRecords
	case GatewayOutboxInsertSQL:
		return f.gatewayRecords
	default:
		return nil
	}
}

func (f *fakeOutboxExecutor) storeForQuery(query string) map[string]OutboxEvent {
	switch query {
	case PaymentOutboxGetByIDSQL, PaymentOutboxListPendingOrRetryableSQL:
		return f.paymentRecords
	case WalletOutboxGetByIDSQL, WalletOutboxListPendingOrRetryableSQL:
		return f.walletRecords
	case GatewayOutboxGetByIDSQL, GatewayOutboxListPendingOrRetryableSQL:
		return f.gatewayRecords
	default:
		return nil
	}
}

func outboxValues(record OutboxEvent) []any {
	var lastAttemptedAt any
	if record.Attempt.LastAttemptedAt != nil {
		lastAttemptedAt = *record.Attempt.LastAttemptedAt
	}
	var lastOutcomeAt any
	if record.Attempt.LastOutcomeAt != nil {
		lastOutcomeAt = *record.Attempt.LastOutcomeAt
	}
	var lastOutcomeDetail any
	if record.Attempt.LastOutcomeDetail != "" {
		lastOutcomeDetail = record.Attempt.LastOutcomeDetail
	}
	return []any{
		record.EventID,
		record.AggregateType,
		record.AggregateID,
		record.EventType,
		[]byte(record.Payload),
		string(record.LifecycleState),
		lastAttemptedAt,
		lastOutcomeAt,
		lastOutcomeDetail,
		record.CreatedAt,
		record.UpdatedAt,
	}
}

func sampleOutboxEvent(state OutboxLifecycleState) OutboxEvent {
	now := time.Date(2026, 5, 6, 12, 0, 0, 0, time.UTC)
	attemptedAt := now.Add(5 * time.Minute)
	outcomeAt := now.Add(6 * time.Minute)
	return OutboxEvent{
		EventID:        "evt-1",
		AggregateType:  "payment",
		AggregateID:    "pay-1",
		EventType:      "payment.requested",
		Payload:        []byte(`{"payment_id":"pay-1"}`),
		LifecycleState: state,
		Attempt: OutboxAttemptMetadata{
			LastAttemptedAt:   &attemptedAt,
			LastOutcomeAt:     &outcomeAt,
			LastOutcomeDetail: "broker timeout",
		},
		CreatedAt: now,
		UpdatedAt: outcomeAt,
	}
}
