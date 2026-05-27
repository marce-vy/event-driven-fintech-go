package app

import (
	"context"
	"testing"

	inmemorydb "github.com/marce-vy/event-driven-fintech-go/internal/infra/db/inmemory"
	"github.com/marce-vy/event-driven-fintech-go/internal/infra/db/pg"
	ucpay "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
	ucwallet "github.com/marce-vy/event-driven-fintech-go/internal/wallet/usecase"
)

func TestAppUsesPostgresRepositories(t *testing.T) {
	a := NewApp()

	if _, ok := a.PaymentRepo().(*pg.PaymentsRepository); !ok {
		t.Fatalf("expected PaymentRepo to be Postgres-backed, got %T", a.PaymentRepo())
	}

	if _, ok := a.WalletRepo().(*pg.WalletRepository); !ok {
		t.Fatalf("expected WalletRepo to be Postgres-backed, got %T", a.WalletRepo())
	}
}

func TestPaymentServiceWiresTxManager(t *testing.T) {
	payRepo := &trackingPaymentRepo{PaymentsRepository: inmemorydb.NewPaymentsRepository()}
	walletRepo := inmemorydb.NewWalletRepository()
	a := NewAppWithRepos(payRepo, walletRepo, nil)

	_, err := a.PaymentService.RequestPayment(context.Background(), ucpay.RequestPaymentInput{
		UserID:      "user-1",
		WalletID:    "wallet-1",
		ServiceID:   "service-1",
		AmountMinor: 1000,
		Currency:    "MXN",
	})
	if err != nil {
		t.Fatalf("request payment failed: %v", err)
	}

	if !payRepo.doCalled {
		t.Fatal("expected payment repo transaction manager to be used")
	}
}

func TestWalletServiceWiresTxManager(t *testing.T) {
	payRepo := inmemorydb.NewPaymentsRepository()
	walletRepo := &trackingWalletRepo{WalletRepository: inmemorydb.NewWalletRepository()}
	a := NewAppWithRepos(payRepo, walletRepo, nil)

	err := a.WalletService.HandleWalletDebitRequested(context.Background(), ucwallet.WalletDebitRequest{
		PaymentID:   "pay-1",
		WalletID:    "wallet-1",
		AmountMinor: 1000,
		Currency:    "MXN",
	})
	_ = err

	if !walletRepo.doCalled {
		t.Fatal("expected wallet repo transaction manager to be used")
	}
}

type trackingPaymentRepo struct {
	*inmemorydb.PaymentsRepository
	doCalled bool
}

func (r *trackingPaymentRepo) Do(ctx context.Context, fn func(tx ucpay.Tx) error) error {
	r.doCalled = true
	return r.PaymentsRepository.Do(ctx, fn)
}

type trackingWalletRepo struct {
	*inmemorydb.WalletRepository
	doCalled bool
}

func (r *trackingWalletRepo) Do(ctx context.Context, fn func(tx ucwallet.Tx) error) error {
	r.doCalled = true
	return r.WalletRepository.Do(ctx, fn)
}
