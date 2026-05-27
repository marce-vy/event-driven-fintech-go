package payments

import (
	"context"
	"errors"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

// TestHandlePaymentRequested_ShouldTransitionToDebiting verifica el happy path.
func TestHandlePaymentRequested_ShouldTransitionToDebiting(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})

	// Crear un pago en estado PENDING
	paymentID := domain.PaymentID("pay-123")
	payment := &domain.Payment{
		ID:          paymentID,
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
		Status:      domain.PaymentStatusPending,
	}
	repo.Create(context.Background(), payment)

	// Act
	err := svc.HandlePaymentRequested(context.Background(), paymentID)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	// Verificar que el estado cambió a DEBITING
	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusDebiting {
		t.Errorf("expected status DEBITING, got: %s", updated.Status)
	}

	// Verificar que se publicó WalletDebitRequested
	if len(walletCmdPub.events) != 1 {
		t.Fatalf("expected 1 wallet command published, got: %d", len(walletCmdPub.events))
	}
}

func TestHandlePaymentRequested_ShouldCommitDebitingAndPendingOutboxEvent(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	outbox := &mockPaymentOutboxRecorder{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})
	svc.txm = &mockPaymentTxManager{
		repo:   repo,
		outbox: outbox,
	}

	paymentID := domain.PaymentID("pay-123")
	payment := &domain.Payment{
		ID:          paymentID,
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
		Status:      domain.PaymentStatusPending,
	}
	repo.Create(context.Background(), payment)

	// Act
	err := svc.HandlePaymentRequested(context.Background(), paymentID)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusDebiting {
		t.Fatalf("expected status DEBITING, got: %s", updated.Status)
	}

	if len(walletCmdPub.events) != 1 {
		t.Fatalf("expected 1 wallet command published, got: %d", len(walletCmdPub.events))
	}

	if len(outbox.events) != 1 {
		t.Fatalf("expected 1 pending outbox event for HandlePaymentRequested, got: %d", len(outbox.events))
	}
}

func TestHandlePaymentRequested_ShouldRollbackWhenOutboxWriteFails(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentID := domain.PaymentID("pay-123")
	payment := &domain.Payment{
		ID:          paymentID,
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
		Status:      domain.PaymentStatusPending,
	}
	repo.Create(context.Background(), payment)

	outbox := &mockPaymentOutboxWriter{failErr: errors.New("outbox unavailable")}
	txm := &mockPaymentTxManager{
		repo:   repo,
		outbox: outbox,
	}
	svc := NewPaymentsService(repo, nil, &mockPaymentCommandPublisher{}, &mockWalletCommandPublisher{}, &mockGatewayCommandPublisher{}, &mockPaymentEventPublisher{}, &mockLogger{}, &mockMetrics{})
	svc.txm = txm

	// Act
	err := svc.HandlePaymentRequested(context.Background(), paymentID)

	// Assert
	if err == nil {
		t.Fatal("expected error when outbox write fails, got nil")
	}

	if !txm.doCalled {
		t.Fatal("expected payment transaction manager to be used")
	}

	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusPending {
		t.Fatalf("expected payment status to remain PENDING after rollback, got: %s", updated.Status)
	}

	if outbox.createCalls != 1 {
		t.Fatalf("expected one outbox write attempt, got: %d", outbox.createCalls)
	}
}

// TestHandlePaymentRequested_ShouldBeIdempotent_WhenNotPending verifica idempotencia.
func TestHandlePaymentRequested_ShouldBeIdempotent_WhenNotPending(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})

	// Crear un pago que YA está en DEBITING
	paymentID := domain.PaymentID("pay-already-debiting")
	payment := &domain.Payment{
		ID:          paymentID,
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
		Status:      domain.PaymentStatusDebiting, // Ya procesado
	}
	repo.Create(context.Background(), payment)

	// Act
	err := svc.HandlePaymentRequested(context.Background(), paymentID)

	// Assert
	if err != nil {
		t.Fatalf("expected no error (idempotent), got: %v", err)
	}

	// Verificar que NO se publicó nada
	if len(walletCmdPub.events) != 0 {
		t.Errorf("expected 0 wallet commands (idempotent), got: %d", len(walletCmdPub.events))
	}

	// Verificar que el estado no cambió
	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusDebiting {
		t.Errorf("expected status to remain DEBITING, got: %s", updated.Status)
	}
}

func TestHandlePaymentRequested_ShouldIgnore_WhenPaymentNotPending(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	outbox := &mockPaymentOutboxRecorder{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})
	svc.txm = &mockPaymentTxManager{
		repo:   repo,
		outbox: outbox,
	}

	paymentID := domain.PaymentID("pay-not-pending")
	payment := &domain.Payment{
		ID:          paymentID,
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
		Status:      domain.PaymentStatusSucceeded,
	}

	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act
	err := svc.HandlePaymentRequested(context.Background(), paymentID)

	// Assert
	if err != nil {
		t.Fatalf("expected no error when payment is not pending, got: %v", err)
	}

	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusSucceeded {
		t.Fatalf("expected status to remain SUCCEEDED, got: %s", updated.Status)
	}

	if len(walletCmdPub.events) != 0 {
		t.Fatalf("expected no wallet commands for non-pending payment, got: %d", len(walletCmdPub.events))
	}

	if len(outbox.events) != 0 {
		t.Fatalf("expected no outbox events for non-pending payment, got: %d", len(outbox.events))
	}
}

// TestHandlePaymentRequested_ShouldReturnError_WhenPaymentNotFound verifica error.
func TestHandlePaymentRequested_ShouldReturnError_WhenPaymentNotFound(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})

	// Act
	err := svc.HandlePaymentRequested(context.Background(), "non-existent-id")

	// Assert
	if err == nil {
		t.Fatal("expected error when payment not found, got nil")
	}
}
