package pg

import (
	"context"

	ucwallet "github.com/marce-vy/event-driven-fintech-go/internal/wallet/usecase"
)

type WalletOutboxRepository struct {
	base outboxRepository
}

func NewWalletOutboxRepository(executor QueryExecutor) *WalletOutboxRepository {
	return &WalletOutboxRepository{
		base: outboxRepository{
			executor: executor,
			label:    "wallet",
			queries: outboxQueries{
				insert:                 WalletOutboxInsertSQL,
				getByID:                WalletOutboxGetByIDSQL,
				listPendingOrRetryable: WalletOutboxListPendingOrRetryableSQL,
			},
		},
	}
}

func (r *WalletOutboxRepository) Create(ctx context.Context, event *OutboxEvent) error {
	return r.base.Create(ctx, event)
}

func (r *WalletOutboxRepository) CreateOutboxEvent(ctx context.Context, event ucwallet.OutboxEvent) error {
	infraEvent := OutboxEvent{
		EventID:        event.EventID,
		AggregateType:  event.AggregateType,
		AggregateID:    event.AggregateID,
		EventType:      event.EventType,
		Payload:        event.Payload,
		LifecycleState: OutboxLifecycleState(event.LifecycleState),
	}

	return r.base.Create(ctx, &infraEvent)
}

func (r *WalletOutboxRepository) GetByID(ctx context.Context, eventID string) (*OutboxEvent, error) {
	return r.base.GetByID(ctx, eventID)
}

func (r *WalletOutboxRepository) ListPendingOrRetryable(ctx context.Context, limit int) ([]OutboxEvent, error) {
	return r.base.ListPendingOrRetryable(ctx, limit)
}
