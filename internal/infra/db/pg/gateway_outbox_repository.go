package pg

import "context"

type GatewayOutboxRepository struct {
	base outboxRepository
}

func NewGatewayOutboxRepository(executor QueryExecutor) *GatewayOutboxRepository {
	return &GatewayOutboxRepository{
		base: outboxRepository{
			executor: executor,
			label:    "gateway",
			queries: outboxQueries{
				insert:                 GatewayOutboxInsertSQL,
				getByID:                GatewayOutboxGetByIDSQL,
				listPendingOrRetryable: GatewayOutboxListPendingOrRetryableSQL,
			},
		},
	}
}

func (r *GatewayOutboxRepository) Create(ctx context.Context, event *OutboxEvent) error {
	return r.base.Create(ctx, event)
}

func (r *GatewayOutboxRepository) GetByID(ctx context.Context, eventID string) (*OutboxEvent, error) {
	return r.base.GetByID(ctx, eventID)
}

func (r *GatewayOutboxRepository) ListPendingOrRetryable(ctx context.Context, limit int) ([]OutboxEvent, error) {
	return r.base.ListPendingOrRetryable(ctx, limit)
}
