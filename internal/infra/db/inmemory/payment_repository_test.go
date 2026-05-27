package inmemory

import (
	"context"
	"errors"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	ucpay "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
)

func TestPaymentsRepository_Do_CommitsPaymentAndOutbox(t *testing.T) {
	repo := NewPaymentsRepository()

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

		event, err := ucpay.NewPaymentRequestedOutboxEvent("evt-1", ucpay.PaymentRequested{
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
		return tx.Outbox().CreateOutboxEvent(context.Background(), event)
	})

	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if _, ok := repo.storage["pay-1"]; !ok {
		t.Fatal("expected payment to be committed")
	}
	if _, ok := repo.outbox["evt-1"]; !ok {
		t.Fatal("expected outbox event to be committed")
	}
}

func TestPaymentsRepository_Do_RollsBackOnError(t *testing.T) {
	repo := NewPaymentsRepository()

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
		return errors.New("boom")
	})

	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if len(repo.storage) != 0 {
		t.Fatalf("expected rollback to leave storage empty, got %d payments", len(repo.storage))
	}
	if len(repo.outbox) != 0 {
		t.Fatalf("expected rollback to leave outbox empty, got %d events", len(repo.outbox))
	}
}
