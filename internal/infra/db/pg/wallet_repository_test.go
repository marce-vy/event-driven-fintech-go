//nolint:wsl // adapter test scaffolding keeps control flow explicit
package pg

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	ucwallet "github.com/marce-vy/event-driven-fintech-go/internal/wallet/usecase"
)

type walletTxState struct {
	beginCalls    int
	commitCalls   int
	rollbackCalls int
}

type walletTxConnector struct {
	state *walletTxState
}

func (c *walletTxConnector) Connect(context.Context) (driver.Conn, error) {
	return &walletTxConn{state: c.state}, nil
}

func (c *walletTxConnector) Driver() driver.Driver {
	return walletTxDriver{}
}

type walletTxDriver struct{}

func (walletTxDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("use connector")
}

type walletTxConn struct {
	state *walletTxState
}

func (c *walletTxConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare not supported")
}

func (c *walletTxConn) Close() error { return nil }

func (c *walletTxConn) Begin() (driver.Tx, error) {
	return c.BeginTx(context.Background(), driver.TxOptions{})
}

func (c *walletTxConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	c.state.beginCalls++
	return &walletTxDriverTx{state: c.state}, nil
}

type walletTxDriverTx struct {
	state *walletTxState
}

func (tx *walletTxDriverTx) Commit() error {
	tx.state.commitCalls++
	return nil
}

func (tx *walletTxDriverTx) Rollback() error {
	tx.state.rollbackCalls++
	return nil
}

type fakeWalletTxStarter struct {
	db *sql.DB
}

func (s *fakeWalletTxStarter) BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error) {
	return s.db.BeginTx(ctx, opts)
}

type fakeWalletExecutor struct {
	walletUpdates   int
	movementCreates int
	outboxCreates   int
	outboxErr       error
	lastQuery       string
}

func (e *fakeWalletExecutor) QueryRowContext(_ context.Context, _ string, _ ...any) RowScanner {
	return &walletTxRowScanner{err: errors.New("query not supported")}
}

func (e *fakeWalletExecutor) QueryContext(_ context.Context, _ string, _ ...any) (RowsScanner, error) {
	return nil, errors.New("query not supported")
}

func (e *fakeWalletExecutor) ExecContext(_ context.Context, query string, _ ...any) (sql.Result, error) {
	e.lastQuery = query
	switch query {
	case UpdateWalletBalanceSQL:
		e.walletUpdates++
		return fakeResult{affected: 1}, nil
	case InsertWalletMovementSQL:
		e.movementCreates++
		return fakeResult{affected: 1}, nil
	case WalletOutboxInsertSQL:
		e.outboxCreates++
		if e.outboxErr != nil {
			return nil, e.outboxErr
		}
		return fakeResult{affected: 1}, nil
	default:
		return nil, errors.New("unexpected query")
	}
}

func (e *fakeWalletExecutor) WithTx(_ *sql.Tx) QueryExecutor {
	return e
}

type fakeResult struct {
	affected int64
}

func (r fakeResult) LastInsertId() (int64, error) { return 0, nil }
func (r fakeResult) RowsAffected() (int64, error) { return r.affected, nil }

func newWalletTestRepo(t *testing.T) (*WalletRepository, *fakeWalletExecutor, *walletTxState) {
	t.Helper()
	state := &walletTxState{}
	db := sql.OpenDB(&walletTxConnector{state: state})
	t.Cleanup(func() { _ = db.Close() })
	exec := &fakeWalletExecutor{}
	repo := NewWalletRepository(exec, &fakeWalletTxStarter{db: db})
	return repo, exec, state
}

func TestWalletRepository_Do_CommitsWalletMovementAndOutbox(t *testing.T) {
	repo, exec, state := newWalletTestRepo(t)

	err := repo.Do(context.Background(), func(tx ucwallet.Tx) error {
		if err := tx.Wallets().UpdateBalance(context.Background(), "wallet-1", 900); err != nil {
			return err
		}

		if err := tx.Movements().InsertMovement(context.Background(), &domain.Movement{
			ID:             "mov-1",
			WalletID:       "wallet-1",
			Type:           domain.MovementDebit,
			AmountMinor:    100,
			Reason:         "payment debit",
			ReferenceType:  "payment",
			ReferenceID:    "pay-1",
			IdempotencyKey: "pay-1:debit",
		}); err != nil {
			return err
		}

		outboxEvent, err := ucwallet.NewWalletDebitedOutboxEvent("evt-1", ucwallet.WalletDebited{
			PaymentID:   "pay-1",
			WalletID:    "wallet-1",
			AmountMinor: 100,
			Currency:    "MXN",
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
	if exec.walletUpdates != 1 {
		t.Fatalf("expected 1 wallet update, got %d", exec.walletUpdates)
	}
	if exec.movementCreates != 1 {
		t.Fatalf("expected 1 movement insert, got %d", exec.movementCreates)
	}
	if exec.outboxCreates != 1 {
		t.Fatalf("expected 1 outbox insert, got %d", exec.outboxCreates)
	}
	if exec.lastQuery != WalletOutboxInsertSQL {
		t.Fatalf("expected outbox insert query, got %q", exec.lastQuery)
	}
}

func TestWalletRepository_Do_RollsBackWhenCallbackFails(t *testing.T) {
	repo, exec, state := newWalletTestRepo(t)

	err := repo.Do(context.Background(), func(tx ucwallet.Tx) error {
		if err := tx.Wallets().UpdateBalance(context.Background(), "wallet-1", 900); err != nil {
			return err
		}
		return errors.New("boom")
	})

	if err == nil {
		t.Fatal("expected error when callback fails, got nil")
	}

	if state.beginCalls != 1 || state.commitCalls != 0 || state.rollbackCalls != 1 {
		t.Fatalf("unexpected tx counts: %+v", state)
	}
	if exec.walletUpdates != 1 {
		t.Fatalf("expected 1 wallet update attempt, got %d", exec.walletUpdates)
	}
	if exec.movementCreates != 0 {
		t.Fatalf("expected no movement inserts, got %d", exec.movementCreates)
	}
	if exec.outboxCreates != 0 {
		t.Fatalf("expected no outbox inserts, got %d", exec.outboxCreates)
	}
}

func TestWalletRepository_Do_RollsBackWhenOutboxFails(t *testing.T) {
	repo, exec, state := newWalletTestRepo(t)
	exec.outboxErr = errors.New("outbox failed")

	err := repo.Do(context.Background(), func(tx ucwallet.Tx) error {
		if err := tx.Wallets().UpdateBalance(context.Background(), "wallet-1", 900); err != nil {
			return err
		}

		if err := tx.Movements().InsertMovement(context.Background(), &domain.Movement{
			ID:             "mov-1",
			WalletID:       "wallet-1",
			Type:           domain.MovementDebit,
			AmountMinor:    100,
			Reason:         "payment debit",
			ReferenceType:  "payment",
			ReferenceID:    "pay-1",
			IdempotencyKey: "pay-1:debit",
		}); err != nil {
			return err
		}

		outboxEvent, err := ucwallet.NewWalletDebitedOutboxEvent("evt-1", ucwallet.WalletDebited{
			PaymentID:   "pay-1",
			WalletID:    "wallet-1",
			AmountMinor: 100,
			Currency:    "MXN",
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
	if exec.walletUpdates != 1 {
		t.Fatalf("expected 1 wallet update attempt, got %d", exec.walletUpdates)
	}
	if exec.movementCreates != 1 {
		t.Fatalf("expected 1 movement insert attempt, got %d", exec.movementCreates)
	}
	if exec.outboxCreates != 1 {
		t.Fatalf("expected 1 outbox insert attempt, got %d", exec.outboxCreates)
	}
}

type walletTxRowScanner struct {
	err error
}

func (f *walletTxRowScanner) Scan(_ ...any) error {
	return f.err
}
