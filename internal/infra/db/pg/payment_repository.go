package pg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
	ucpay "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
)

type PaymentsRepository struct {
	executor  QueryExecutor
	txStarter TxStarter
}

func NewPaymentsRepository(executor QueryExecutor, txStarter ...TxStarter) *PaymentsRepository {
	repo := &PaymentsRepository{executor: executor}
	if len(txStarter) > 0 {
		repo.txStarter = txStarter[0]
	}
	return repo
}

// SetExecutorForTest allows injecting a fake executor in tests.
func (r *PaymentsRepository) SetExecutorForTest(exec QueryExecutor) {
	r.executor = exec
}

func (r *PaymentsRepository) Do(ctx context.Context, fn func(tx ucpay.Tx) error) error {
	if r.txStarter == nil {
		return errors.New("payment tx starter not configured")
	}

	tx, err := r.txStarter.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelSerializable})
	if err != nil {
		return wrapTransient(err)
	}
	if tx == nil {
		return errors.New("payment transaction is nil")
	}
	defer func() {
		_ = tx.Rollback()
	}()

	txExec := r.executor.WithTx(tx)
	txRepo := &PaymentsRepository{executor: txExec}
	txOutbox := &paymentOutboxTxWriter{repo: NewPaymentOutboxRepository(txExec)}

	if err := fn(&paymentTx{
		payments: txRepo,
		outbox:   txOutbox,
	}); err != nil {
		return err
	}

	return wrapTransient(tx.Commit())
}

func (r *PaymentsRepository) Create(ctx context.Context, p *domain.Payment) error {
	amountStr := toDecimalString(p.AmountMinor)
	_, err := r.executor.ExecContext(
		ctx,
		InsertPaymentSQL,
		string(p.ID),
		p.UserID,
		p.WalletID,
		p.ServiceID,
		amountStr,
		p.Currency,
		string(p.Status),
		string(p.GatewayStatus),
		p.GatewayChargeID,
		p.FailureReason,
		p.RetryCount,
	)
	if err != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return errtax.Retryable(err)
	}
	return err
}

func (r *PaymentsRepository) GetByID(ctx context.Context, id domain.PaymentID) (*domain.Payment, error) {
	var (
		p                    domain.Payment
		amountStr            string
		createdAt, updatedAt time.Time
	)
	row := r.executor.QueryRowContext(ctx, GetPaymentByIDSQL, string(id))
	err := row.Scan(
		&p.ID,
		&p.UserID,
		&p.WalletID,
		&p.ServiceID,
		&amountStr,
		&p.Currency,
		&p.Status,
		&p.GatewayStatus,
		&p.GatewayChargeID,
		&p.FailureReason,
		&p.RetryCount,
		&createdAt,
		&updatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errors.New("payment not found")
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, errtax.Retryable(err)
		}
		return nil, err
	}
	amountMinor, err := parseDecimalToMinor(amountStr)
	if err != nil {
		return nil, err
	}
	p.AmountMinor = amountMinor
	p.CreatedAt = createdAt
	p.UpdatedAt = updatedAt
	return &p, nil
}

func (r *PaymentsRepository) Update(ctx context.Context, p *domain.Payment) error {
	res, err := r.executor.ExecContext(
		ctx,
		UpdatePaymentSQL,
		string(p.ID),
		string(p.Status),
		string(p.GatewayStatus),
		p.GatewayChargeID,
		p.FailureReason,
		p.RetryCount,
	)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return errtax.Retryable(err)
		}
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return errtax.Retryable(err)
		}
		return err
	}
	if affected == 0 {
		return errors.New("payment not found")
	}
	return nil
}

type paymentTx struct {
	payments ucpay.Repository
	outbox   ucpay.OutboxWriter
}

func (t *paymentTx) Payments() ucpay.Repository {
	return t.payments
}

func (t *paymentTx) Outbox() ucpay.OutboxWriter {
	return t.outbox
}

type paymentOutboxTxWriter struct {
	repo *PaymentOutboxRepository
}

func (w *paymentOutboxTxWriter) CreateOutboxEvent(ctx context.Context, event ucpay.OutboxEvent) error {
	infraEvent, err := toInfraPaymentOutboxEvent(event)
	if err != nil {
		return err
	}
	return w.repo.Create(ctx, &infraEvent)
}

func toInfraPaymentOutboxEvent(event ucpay.OutboxEvent) (OutboxEvent, error) {
	lifecycle := OutboxLifecycleState(event.LifecycleState)
	if err := validateOutboxLifecycleState(lifecycle); err != nil {
		return OutboxEvent{}, fmt.Errorf("invalid payment outbox lifecycle state: %w", err)
	}
	payload, err := normalizeOutboxPayload(event.Payload)
	if err != nil {
		return OutboxEvent{}, err
	}
	return OutboxEvent{
		EventID:        event.EventID,
		AggregateType:  event.AggregateType,
		AggregateID:    event.AggregateID,
		EventType:      event.EventType,
		Payload:        payload,
		LifecycleState: lifecycle,
	}, nil
}
