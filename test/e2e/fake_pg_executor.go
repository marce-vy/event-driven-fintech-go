package e2e

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	"github.com/marce-vy/event-driven-fintech-go/internal/infra/db/pg"
)

type fakeRow struct {
	values []any
	err    error
}

func (f *fakeRow) Scan(dest ...any) error {
	if f.err != nil {
		return f.err
	}
	for i, v := range f.values {
		switch d := dest[i].(type) {
		case *domain.PaymentID:
			*d = v.(domain.PaymentID)
		case *string:
			*d = v.(string)
		case *domain.PaymentStatus:
			*d = v.(domain.PaymentStatus)
		case *domain.GatewayStatus:
			*d = v.(domain.GatewayStatus)
		case *int:
			*d = v.(int)
		case *int64:
			*d = v.(int64)
		case *domain.WalletID:
			*d = v.(domain.WalletID)
		case *domain.WalletStatus:
			*d = v.(domain.WalletStatus)
		case *time.Time:
			*d = v.(time.Time)
		default:
			return errors.New("unexpected scan dest type")
		}
	}
	return nil
}

type fakeResult struct {
	affected int64
}

func (f *fakeResult) LastInsertId() (int64, error) { return 0, nil }
func (f *fakeResult) RowsAffected() (int64, error) { return f.affected, nil }

type fakeTxStarter struct {
	mu  sync.Mutex
	db  *sql.DB
	err error
}

func (f *fakeTxStarter) BeginTx(_ context.Context, _ *sql.TxOptions) (*sql.Tx, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	if f.db == nil {
		db, err := newStubDB()
		if err != nil {
			return nil, err
		}
		f.db = db
	}
	return f.db.Begin()
}

type fakeExecutor struct {
	mu sync.Mutex

	payments      map[domain.PaymentID]*domain.Payment
	wallets       map[domain.WalletID]*domain.Wallet
	moves         []domain.Movement
	paymentOutbox map[string]pg.OutboxEvent
	walletOutbox  map[string]pg.OutboxEvent

	lastQuery string
	lastArgs  []any
}

func newFakeExecutor() *fakeExecutor {
	return &fakeExecutor{
		payments:      make(map[domain.PaymentID]*domain.Payment),
		wallets:       make(map[domain.WalletID]*domain.Wallet),
		paymentOutbox: make(map[string]pg.OutboxEvent),
		walletOutbox:  make(map[string]pg.OutboxEvent),
	}
}

func (f *fakeExecutor) QueryRowContext(_ context.Context, query string, args ...any) pg.RowScanner {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastQuery = query
	f.lastArgs = args

	switch query {
	case pg.GetPaymentByIDSQL:
		id := domain.PaymentID(args[0].(string))
		p, ok := f.payments[id]
		if !ok {
			return &fakeRow{err: sql.ErrNoRows}
		}
		return &fakeRow{values: []any{
			p.ID, p.UserID, p.WalletID, p.ServiceID,
			toDecimalString(p.AmountMinor), p.Currency, p.Status, p.GatewayStatus,
			p.GatewayChargeID, p.FailureReason, p.RetryCount,
			p.CreatedAt, p.UpdatedAt,
		}}
	case pg.GetWalletForUpdateSQL:
		id := domain.WalletID(args[0].(string))
		w, ok := f.wallets[id]
		if !ok {
			return &fakeRow{err: sql.ErrNoRows}
		}
		return &fakeRow{values: []any{
			w.ID, w.UserID, w.Currency,
			toDecimalString(w.BalanceMinor), w.Status, w.CreatedAt, w.UpdatedAt,
		}}
	default:
		return &fakeRow{err: errors.New("query not supported")}
	}
}

func (f *fakeExecutor) QueryContext(_ context.Context, _ string, _ ...any) (pg.RowsScanner, error) {
	return nil, errors.New("query not supported")
}

func (f *fakeExecutor) ExecContext(_ context.Context, query string, args ...any) (sql.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastQuery = query
	f.lastArgs = args

	switch query {
	case pg.InsertPaymentSQL:
		p := &domain.Payment{
			ID:              domain.PaymentID(args[0].(string)),
			UserID:          args[1].(string),
			WalletID:        args[2].(string),
			ServiceID:       args[3].(string),
			AmountMinor:     parseDecimalToMinor(args[4].(string)),
			Currency:        args[5].(string),
			Status:          domain.PaymentStatus(args[6].(string)),
			GatewayStatus:   domain.GatewayStatus(args[7].(string)),
			GatewayChargeID: args[8].(string),
			FailureReason:   args[9].(string),
			RetryCount:      args[10].(int),
			CreatedAt:       time.Now(),
			UpdatedAt:       time.Now(),
		}
		f.payments[p.ID] = p
		return &fakeResult{affected: 1}, nil
	case pg.UpdatePaymentSQL:
		id := domain.PaymentID(args[0].(string))
		p, ok := f.payments[id]
		if !ok {
			return &fakeResult{affected: 0}, nil
		}
		p.Status = domain.PaymentStatus(args[1].(string))
		p.GatewayStatus = domain.GatewayStatus(args[2].(string))
		p.GatewayChargeID = args[3].(string)
		p.FailureReason = args[4].(string)
		p.RetryCount = args[5].(int)
		p.UpdatedAt = time.Now()
		return &fakeResult{affected: 1}, nil
	case pg.UpdateWalletBalanceSQL:
		id := domain.WalletID(args[0].(string))
		w, ok := f.wallets[id]
		if !ok {
			return &fakeResult{affected: 0}, nil
		}
		w.BalanceMinor = parseDecimalToMinor(args[1].(string))
		w.UpdatedAt = time.Now()
		return &fakeResult{affected: 1}, nil
	case pg.InsertWalletMovementSQL:
		m := domain.Movement{
			ID:             args[0].(string),
			WalletID:       domain.WalletID(args[1].(string)),
			Type:           domain.MovementType(args[2].(string)),
			AmountMinor:    parseDecimalToMinor(args[3].(string)),
			Reason:         args[4].(string),
			ReferenceType:  args[5].(string),
			ReferenceID:    toStringOrEmpty(args[6]),
			IdempotencyKey: args[7].(string),
			CreatedAt:      time.Now(),
		}
		f.moves = append(f.moves, m)

		return &fakeResult{affected: 1}, nil
	case pg.PaymentOutboxInsertSQL:
		f.paymentOutbox[args[0].(string)] = pg.OutboxEvent{
			EventID:        args[0].(string),
			AggregateType:  args[1].(string),
			AggregateID:    args[2].(string),
			EventType:      args[3].(string),
			Payload:        append([]byte(nil), args[4].([]byte)...),
			LifecycleState: pg.OutboxLifecycleState(args[5].(string)),
		}

		return &fakeResult{affected: 1}, nil
	case pg.WalletOutboxInsertSQL:
		f.walletOutbox[args[0].(string)] = pg.OutboxEvent{
			EventID:        args[0].(string),
			AggregateType:  args[1].(string),
			AggregateID:    args[2].(string),
			EventType:      args[3].(string),
			Payload:        append([]byte(nil), args[4].([]byte)...),
			LifecycleState: pg.OutboxLifecycleState(args[5].(string)),
		}

		return &fakeResult{affected: 1}, nil
	default:
		return nil, errors.New("exec not supported")
	}
}

func toStringOrEmpty(v any) string {
	if v == nil {
		return ""
	}
	return v.(string)
}

func (f *fakeExecutor) seedWallet(w *domain.Wallet) {
	f.mu.Lock()
	defer f.mu.Unlock()
	now := time.Now()
	w.CreatedAt = now
	w.UpdatedAt = now
	f.wallets[w.ID] = w
}

func (f *fakeExecutor) WithTx(_ *sql.Tx) pg.QueryExecutor { return f }

func (f *fakeExecutor) hasPaymentOutboxEvent(paymentID, eventType string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	for eventID := range f.paymentOutbox {
		event := f.paymentOutbox[eventID]
		if event.AggregateID == paymentID && event.EventType == eventType {
			return true
		}
	}

	return false
}

func (f *fakeExecutor) hasWalletOutboxEvent(paymentID, eventType string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()

	for eventID := range f.walletOutbox {
		event := f.walletOutbox[eventID]
		if event.AggregateID == paymentID && event.EventType == eventType {
			return true
		}
	}

	return false
}

func toDecimalString(amountMinor int64) string {
	sign := ""
	if amountMinor < 0 {
		sign = "-"
		amountMinor = -amountMinor
	}
	intPart := amountMinor / 100
	fracPart := amountMinor % 100
	return fmt.Sprintf("%s%d.%02d", sign, intPart, fracPart)
}

func parseDecimalToMinor(s string) int64 {
	parts := strings.SplitN(strings.TrimSpace(s), ".", 2)
	intPart := parts[0]
	frac := "00"
	if len(parts) == 2 {
		frac = parts[1]
	}
	if len(frac) == 1 {
		frac += "0"
	}
	if len(frac) > 2 {
		frac = frac[:2]
	}
	val, _ := strconv.ParseInt(intPart+frac, 10, 64)
	if strings.HasPrefix(s, "-") {
		return -val
	}
	return val
}

var registerStubDriverOnce sync.Once

func newStubDB() (*sql.DB, error) {
	registerStubDriverOnce.Do(func() {
		sql.Register("stubtx", stubDriver{})
	})
	return sql.Open("stubtx", "stub")
}

type stubDriver struct{}

func (stubDriver) Open(_ string) (driver.Conn, error) {
	return &stubConn{}, nil
}

type stubConn struct{}

func (c *stubConn) Prepare(_ string) (driver.Stmt, error) { return &stubStmt{}, nil }
func (c *stubConn) Close() error                          { return nil }
func (c *stubConn) Begin() (driver.Tx, error)             { return &stubTx{}, nil }
func (c *stubConn) BeginTx(_ context.Context, _ driver.TxOptions) (driver.Tx, error) {
	return &stubTx{}, nil
}

type stubStmt struct{}

func (s *stubStmt) Close() error  { return nil }
func (s *stubStmt) NumInput() int { return -1 }
func (s *stubStmt) Exec(_ []driver.Value) (driver.Result, error) {
	return stubResult{}, nil
}
func (s *stubStmt) Query(_ []driver.Value) (driver.Rows, error) {
	return &stubRows{}, nil
}

type stubTx struct{}

func (t *stubTx) Commit() error   { return nil }
func (t *stubTx) Rollback() error { return nil }

type stubResult struct{}

func (r stubResult) LastInsertId() (int64, error) { return 0, nil }
func (r stubResult) RowsAffected() (int64, error) { return 0, nil }

type stubRows struct{}

func (r *stubRows) Columns() []string           { return nil }
func (r *stubRows) Close() error                { return nil }
func (r *stubRows) Next(_ []driver.Value) error { return io.EOF }
