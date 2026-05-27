package pg

import "context"

type PaymentOutboxRepository struct {
	base outboxRepository
}

func NewPaymentOutboxRepository(executor QueryExecutor) *PaymentOutboxRepository {
	return &PaymentOutboxRepository{
		base: outboxRepository{
			executor: executor,
			label:    "payment",
			queries: outboxQueries{
				insert:                 PaymentOutboxInsertSQL,
				getByID:                PaymentOutboxGetByIDSQL,
				listPendingOrRetryable: PaymentOutboxListPendingOrRetryableSQL,
			},
		},
	}
}

func (r *PaymentOutboxRepository) Create(ctx context.Context, event *OutboxEvent) error {
	return r.base.Create(ctx, event)
}

func (r *PaymentOutboxRepository) GetByID(ctx context.Context, eventID string) (*OutboxEvent, error) {
	return r.base.GetByID(ctx, eventID)
}

func (r *PaymentOutboxRepository) ListPendingOrRetryable(ctx context.Context, limit int) ([]OutboxEvent, error) {
	return r.base.ListPendingOrRetryable(ctx, limit)
}
