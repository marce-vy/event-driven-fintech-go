package pg

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	ucpay "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
)

type paymentTxState struct {
	beginCalls    int
	commitCalls   int
	rollbackCalls int
}

type paymentTxConnector struct {
	state *paymentTxState
}

func (c *paymentTxConnector) Connect(context.Context) (driver.Conn, error) {
	return &paymentTxConn{state: c.state}, nil
}

func (c *paymentTxConnector) Driver() driver.Driver {
	return paymentTxDriver{}
}

type paymentTxDriver struct{}

func (paymentTxDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("use connector")
}

type paymentTxConn struct {
	state *paymentTxState
}

func (c *paymentTxConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare not supported")
}

func (c *paymentTxConn) Close() error { return nil }

func (c *paymentTxConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *paymentTxConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.state.beginCalls++
	return &paymentTxDriverTx{state: c.state}, nil
}

type paymentTxDriverTx struct {
	state *paymentTxState
}

func (tx *paymentTxDriverTx) Commit() error {
	tx.state.commitCalls++
	return nil
}

func (tx *paymentTxDriverTx) Rollback() error {
	tx.state.rollbackCalls++
	return nil
}

type fakePaymentTxStarter struct {
	db *sql.DB
}

func (s *fakePaymentTxStarter) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	return s.db.BeginTx(ctx, opts)
}

type fakePaymentExecutor struct {
	paymentCreates int
	paymentUpdates int
	outboxCreates  int
	outboxErr      error
	lastQuery      string
}

func (e *fakePaymentExecutor) QueryRowContext(_ context.Context, _ string, _ ...any) RowScanner {
	return &paymentTxRowScanner{err: errors.New("query not supported")}
}

func (e *fakePaymentExecutor) QueryContext(_ context.Context, _ string, _ ...any) (RowsScanner, error) {
	return nil, errors.New("query not supported")
}

func (e *fakePaymentExecutor) ExecContext(_ context.Context, query string, _ ...any) (sql.Result, error) {
	e.lastQuery = query
	switch query {
	case InsertPaymentSQL:
		e.paymentCreates++
		return fakePaymentResult{affected: 1}, nil
	case UpdatePaymentSQL:
		e.paymentUpdates++
		return fakePaymentResult{affected: 1}, nil
	case PaymentOutboxInsertSQL:
		e.outboxCreates++
		if e.outboxErr != nil {
			return nil, e.outboxErr
		}
		return fakePaymentResult{affected: 1}, nil
	default:
		return nil, errors.New("unexpected query")
	}
}

func (e *fakePaymentExecutor) WithTx(_ *sql.Tx) QueryExecutor {
	return e
}

type fakePaymentResult struct {
	affected int64
}

func (r fakePaymentResult) LastInsertId() (int64, error) { return 0, nil }
func (r fakePaymentResult) RowsAffected() (int64, error) { return r.affected, nil }

func newPaymentTestRepo(t *testing.T) (*PaymentsRepository, *fakePaymentExecutor, *paymentTxState) {
	t.Helper()
	state := &paymentTxState{}
	db := sql.OpenDB(&paymentTxConnector{state: state})
	t.Cleanup(func() { _ = db.Close() })
	exec := &fakePaymentExecutor{}
	repo := NewPaymentsRepository(exec, &fakePaymentTxStarter{db: db})
	return repo, exec, state
}

func TestPaymentsRepository_Do_CommitsPaymentAndOutbox(t *testing.T) {
	repo, exec, state := newPaymentTestRepo(t)

	err := repo.Do(context.Background(), func(tx ucpay.Tx) error {
		if err := tx.Payments().Create(context.Background(), &domain.Payment{
			ID:            "pay-1",
			UserID:        "user-1",
			WalletID:      "wallet-1",
			ServiceID:     "svc-1",
			AmountMinor:   1000,
			Currency:      "MXN",
			Status:        domain.PaymentStatusPending,
			GatewayStatus: domain.GatewayUnknown,
		}); err != nil {
			return err
		}

		outboxEvent, err := ucpay.NewPaymentRequestedOutboxEvent("evt-1", ucpay.PaymentRequested{
			PaymentID:   "pay-1",
			UserID:      "user-1",
			WalletID:    "wallet-1",
			ServiceID:   "svc-1",
			AmountMinor: 1000,
			Currency:    "MXN",
			Idempotency: "pay-1",
		})
		if err != nil {
			return err
		}
		return tx.Outbox().CreateOutboxEvent(context.Background(), outboxEvent)
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if state.beginCalls != 1 || state.commitCalls != 1 || state.rollbackCalls != 0 {
		t.Fatalf("unexpected tx counts: %+v", state)
	}
	if exec.paymentCreates != 1 {
		t.Fatalf("expected 1 payment create, got %d", exec.paymentCreates)
	}
	if exec.outboxCreates != 1 {
		t.Fatalf("expected 1 outbox create, got %d", exec.outboxCreates)
	}
	if exec.lastQuery != PaymentOutboxInsertSQL {
		t.Fatalf("expected outbox insert query, got %q", exec.lastQuery)
	}
}

func TestPaymentsRepository_Do_RollsBackWhenOutboxFails(t *testing.T) {
	repo, exec, state := newPaymentTestRepo(t)
	exec.outboxErr = errors.New("outbox failed")

	err := repo.Do(context.Background(), func(tx ucpay.Tx) error {
		if err := tx.Payments().Create(context.Background(), &domain.Payment{
			ID:            "pay-1",
			UserID:        "user-1",
			WalletID:      "wallet-1",
			ServiceID:     "svc-1",
			AmountMinor:   1000,
			Currency:      "MXN",
			Status:        domain.PaymentStatusPending,
			GatewayStatus: domain.GatewayUnknown,
		}); err != nil {
			return err
		}

		outboxEvent, err := ucpay.NewPaymentRequestedOutboxEvent("evt-1", ucpay.PaymentRequested{
			PaymentID:   "pay-1",
			UserID:      "user-1",
			WalletID:    "wallet-1",
			ServiceID:   "svc-1",
			AmountMinor: 1000,
			Currency:    "MXN",
			Idempotency: "pay-1",
		})
		if err != nil {
			return err
		}
		return tx.Outbox().CreateOutboxEvent(context.Background(), outboxEvent)
	})

	if err == nil {
		t.Fatal("expected error when outbox fails, got nil")
	}
	if state.beginCalls != 1 || state.commitCalls != 0 || state.rollbackCalls != 1 {
		t.Fatalf("unexpected tx counts: %+v", state)
	}
	if exec.paymentCreates != 1 {
		t.Fatalf("expected payment create attempt, got %d", exec.paymentCreates)
	}
	if exec.outboxCreates != 1 {
		t.Fatalf("expected outbox create attempt, got %d", exec.outboxCreates)
	}
}

type paymentTxRowScanner struct {
	err error
}

func (f *paymentTxRowScanner) Scan(_ ...any) error {
	return f.err
}
