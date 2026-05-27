package pg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
	ucwallet "github.com/marce-vy/event-driven-fintech-go/internal/wallet/usecase"
)

// RowScanner abstracts sql.Row/Tx row scanning for testability.
type RowScanner interface {
	Scan(dest ...any) error
}

// RowsScanner abstracts sql.Rows scanning for testability.
type RowsScanner interface {
	RowScanner
	Next() bool
	Close() error
	Err() error
}

// QueryRower abstracts QueryRowContext for testability.
type QueryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) RowScanner
}

// Queryer abstracts QueryContext for testability.
type Queryer interface {
	QueryContext(ctx context.Context, query string, args ...any) (RowsScanner, error)
}

// ExecContexter abstracts ExecContext for testability.
type ExecContexter interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// DBExecutor abstracts the minimal DB methods used by sqlQueryExecutor.
type DBExecutor interface {
	QueryRower
	Queryer
	ExecContexter
}

type QueryExecutor interface {
	QueryRower
	Queryer
	ExecContexter
	WithTx(tx *sql.Tx) QueryExecutor
}

// TxStarter abstracts beginning a transaction.
type TxStarter interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

type sqlQueryExecutor struct {
	db DBExecutor
	tx *sql.Tx
}

func NewSQLQueryExecutor(db DBExecutor) *sqlQueryExecutor {
	return &sqlQueryExecutor{db: db}
}

type sqlDBAdapter struct {
	db *sql.DB
}

func (a sqlDBAdapter) QueryRowContext(ctx context.Context, query string, args ...any) RowScanner {
	return a.db.QueryRowContext(ctx, query, args...)
}

func (a sqlDBAdapter) QueryContext(ctx context.Context, query string, args ...any) (RowsScanner, error) {
	return a.db.QueryContext(ctx, query, args...)
}

func (a sqlDBAdapter) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return a.db.ExecContext(ctx, query, args...)
}

func NewSQLQueryExecutorFromDB(db *sql.DB) *sqlQueryExecutor {
	return NewSQLQueryExecutor(sqlDBAdapter{db: db})
}

type noopDBExecutor struct{}

func (noopDBExecutor) QueryRowContext(_ context.Context, _ string, _ ...any) RowScanner {
	return &noopRowScanner{err: errors.New("noop executor")}
}

func (noopDBExecutor) QueryContext(_ context.Context, _ string, _ ...any) (RowsScanner, error) {
	return nil, errors.New("noop executor")
}

func (noopDBExecutor) ExecContext(_ context.Context, _ string, _ ...any) (sql.Result, error) {
	return nil, errors.New("noop executor")
}

func NewNoopQueryExecutor() *sqlQueryExecutor {
	return NewSQLQueryExecutor(noopDBExecutor{})
}

type noopRowScanner struct {
	err error
}

func (f *noopRowScanner) Scan(_ ...any) error {
	return f.err
}

type noopTxStarter struct{}

func (noopTxStarter) BeginTx(_ context.Context, _ *sql.TxOptions) (*sql.Tx, error) {
	return &sql.Tx{}, nil
}

func NewNoopTxStarter() TxStarter {
	return noopTxStarter{}
}

func (e *sqlQueryExecutor) QueryRowContext(ctx context.Context, query string, args ...any) RowScanner {
	if e.tx != nil {
		return e.tx.QueryRowContext(ctx, query, args...)
	}
	return e.db.QueryRowContext(ctx, query, args...)
}

func (e *sqlQueryExecutor) QueryContext(ctx context.Context, query string, args ...any) (RowsScanner, error) {
	if e.tx != nil {
		return e.tx.QueryContext(ctx, query, args...)
	}
	return e.db.QueryContext(ctx, query, args...)
}

func (e *sqlQueryExecutor) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	if e.tx != nil {
		return e.tx.ExecContext(ctx, query, args...)
	}
	return e.db.ExecContext(ctx, query, args...)
}

func (e *sqlQueryExecutor) WithTx(tx *sql.Tx) QueryExecutor {
	return &sqlQueryExecutor{db: e.db, tx: tx}
}

type WalletRepository struct {
	executor  QueryExecutor
	txStarter TxStarter
}

type walletTx struct {
	executor QueryExecutor
	outbox   *WalletOutboxRepository
}

func (t *walletTx) Wallets() ucwallet.WalletStore {
	return t
}

func (t *walletTx) Movements() ucwallet.MovementWriter {
	return t
}

func (t *walletTx) Outbox() ucwallet.OutboxWriter {
	return t.outbox
}

func NewWalletRepository(executor QueryExecutor, txStarter TxStarter) *WalletRepository {
	if executor == nil || txStarter == nil {
		panic("wallet repository requires executor and txStarter")
	}
	return &WalletRepository{
		executor:  executor,
		txStarter: txStarter,
	}
}

// Do adapta el contrato TxManager a la implementación actual.
func (r *WalletRepository) Do(ctx context.Context, fn func(tx ucwallet.Tx) error) error {
	tx, err := r.txStarter.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return wrapTransient(err)
	}
	if tx == nil {
		return errors.New("tx starter returned nil transaction")
	}
	defer func() {
		_ = tx.Rollback()
	}()

	txRepo := &walletTx{executor: r.executor.WithTx(tx)}
	txRepo.outbox = NewWalletOutboxRepository(txRepo.executor)
	if err := fn(txRepo); err != nil {
		return err
	}

	return wrapTransient(tx.Commit())
}

func (r *WalletRepository) GetForUpdate(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
	return getForUpdate(ctx, r.executor, id)
}

func (t *walletTx) GetForUpdate(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
	return getForUpdate(ctx, t.executor, id)
}

func getForUpdate(ctx context.Context, exec QueryExecutor, id domain.WalletID) (*domain.Wallet, error) {
	var (
		w                    domain.Wallet
		balance              string
		createdAt, updatedAt time.Time
	)
	row := exec.QueryRowContext(ctx, GetWalletForUpdateSQL, string(id))
	err := row.Scan(
		&w.ID,
		&w.UserID,
		&w.Currency,
		&balance,
		&w.Status,
		&createdAt,
		&updatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("wallet not found: %s", id)
		}
		return nil, wrapTransient(err)
	}
	balanceMinor, err := parseDecimalToMinor(balance)
	if err != nil {
		return nil, err
	}
	w.BalanceMinor = balanceMinor
	w.CreatedAt = createdAt
	w.UpdatedAt = updatedAt
	return &w, nil
}

func (r *WalletRepository) UpdateBalance(ctx context.Context, id domain.WalletID, newBalanceMinor int64) error {
	return updateBalance(ctx, r.executor, id, newBalanceMinor)
}

func (t *walletTx) UpdateBalance(ctx context.Context, id domain.WalletID, newBalanceMinor int64) error {
	return updateBalance(ctx, t.executor, id, newBalanceMinor)
}

func updateBalance(ctx context.Context, exec QueryExecutor, id domain.WalletID, newBalanceMinor int64) error {
	balanceStr := toDecimalString(newBalanceMinor)
	res, err := exec.ExecContext(ctx, UpdateWalletBalanceSQL, string(id), balanceStr)
	if err != nil {
		return wrapTransient(err)
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return wrapTransient(err)
	}
	if affected == 0 {
		return fmt.Errorf("wallet not found: %s", id)
	}
	return nil
}

func (r *WalletRepository) InsertMovement(ctx context.Context, m *domain.Movement) error {
	return insertMovement(ctx, r.executor, m)
}

func (t *walletTx) InsertMovement(ctx context.Context, m *domain.Movement) error {
	return insertMovement(ctx, t.executor, m)
}

func insertMovement(ctx context.Context, exec QueryExecutor, m *domain.Movement) error {
	amountStr := toDecimalString(m.AmountMinor)

	var refID any
	if m.ReferenceID == "" {
		refID = nil
	} else {
		refID = m.ReferenceID
	}

	res, err := exec.ExecContext(
		ctx,
		InsertWalletMovementSQL,
		m.ID,
		string(m.WalletID),
		string(m.Type),
		amountStr,
		m.Reason,
		m.ReferenceType,
		refID,
		m.IdempotencyKey,
	)
	if err != nil {
		return wrapTransient(err)
	}

	affected, err := res.RowsAffected()
	if err != nil {
		return wrapTransient(err)
	}

	if affected == 0 {
		return ucwallet.ErrDuplicateMovement
	}

	return nil
}

func wrapTransient(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return errtax.Retryable(err)
	}
	return err
}
