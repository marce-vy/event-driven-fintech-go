package payments

import (
	"context"
	"errors"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

// TestHandleWalletDebited_ShouldTransitionToCharging verifica el happy path.
func TestHandleWalletDebited_ShouldTransitionToCharging(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})

	// Crear un pago en estado DEBITING
	paymentID := domain.PaymentID("pay-123")
	payment := &domain.Payment{
		ID:            paymentID,
		UserID:        "user-123",
		WalletID:      "wallet-456",
		ServiceID:     "service-789",
		AmountMinor:   10000,
		Currency:      "MXN",
		Status:        domain.PaymentStatusDebiting,
		GatewayStatus: domain.GatewayUnknown,
	}

	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act
	err := svc.HandleWalletDebited(context.Background(), paymentID)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	// Verificar que el estado cambió a CHARGING
	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusCharging {
		t.Errorf("expected status CHARGING, got: %s", updated.Status)
	}

	if updated.GatewayStatus != domain.GatewayPending {
		t.Errorf("expected gateway status PENDING, got: %s", updated.GatewayStatus)
	}

	// Verificar que se publicó GatewayChargeRequested
	if len(gatewayCmdPub.events) != 1 {
		t.Fatalf("expected 1 gateway command published, got: %d", len(gatewayCmdPub.events))
	}
}

func TestHandleWalletDebited_ShouldCommitChargingAndPendingOutboxEvent(t *testing.T) {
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
		ID:            paymentID,
		UserID:        "user-123",
		WalletID:      "wallet-456",
		ServiceID:     "service-789",
		AmountMinor:   10000,
		Currency:      "MXN",
		Status:        domain.PaymentStatusDebiting,
		GatewayStatus: domain.GatewayUnknown,
	}

	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act
	err := svc.HandleWalletDebited(context.Background(), paymentID)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusCharging {
		t.Fatalf("expected status CHARGING, got: %s", updated.Status)
	}

	if updated.GatewayStatus != domain.GatewayPending {
		t.Fatalf("expected gateway status PENDING, got: %s", updated.GatewayStatus)
	}

	if len(gatewayCmdPub.events) != 1 {
		t.Fatalf("expected 1 gateway command published, got: %d", len(gatewayCmdPub.events))
	}

	if len(outbox.events) != 1 {
		t.Fatalf("expected 1 pending outbox event for HandleWalletDebited, got: %d", len(outbox.events))
	}
}

func TestHandleWalletDebited_ShouldRollbackWhenOutboxWriteFails(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	outbox := &mockPaymentOutboxWriter{failErr: errors.New("outbox unavailable")}
	txm := &mockPaymentTxManager{
		repo:   repo,
		outbox: outbox,
	}
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})
	svc.txm = txm

	paymentID := domain.PaymentID("pay-123")
	payment := &domain.Payment{
		ID:            paymentID,
		UserID:        "user-123",
		WalletID:      "wallet-456",
		ServiceID:     "service-789",
		AmountMinor:   10000,
		Currency:      "MXN",
		Status:        domain.PaymentStatusDebiting,
		GatewayStatus: domain.GatewayUnknown,
	}

	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act
	err := svc.HandleWalletDebited(context.Background(), paymentID)

	// Assert
	if err == nil {
		t.Fatal("expected error when outbox write fails, got nil")
	}

	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusDebiting {
		t.Fatalf("expected status to remain DEBITING after rollback, got: %s", updated.Status)
	}

	if updated.GatewayStatus != domain.GatewayUnknown {
		t.Fatalf("expected gateway status to remain UNKNOWN after rollback, got: %s", updated.GatewayStatus)
	}

	if outbox.createCalls != 1 {
		t.Fatalf("expected one outbox write attempt, got: %d", outbox.createCalls)
	}

	if len(gatewayCmdPub.events) != 0 {
		t.Fatalf("expected no gateway commands after rollback, got: %d", len(gatewayCmdPub.events))
	}

	if len(paymentEventPub.completedEvents) != 0 {
		t.Fatalf("expected no payment completion events after rollback, got: %d", len(paymentEventPub.completedEvents))
	}
}

func TestHandleWalletDebitRejected_ShouldRollbackWhenOutboxWriteFails(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	outbox := &mockPaymentOutboxWriter{failErr: errors.New("outbox unavailable")}
	txm := &mockPaymentTxManager{
		repo:   repo,
		outbox: outbox,
	}
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})
	svc.txm = txm

	paymentID := domain.PaymentID("pay-123")
	payment := &domain.Payment{
		ID:          paymentID,
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
		Status:      domain.PaymentStatusDebiting,
	}

	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act
	err := svc.HandleWalletDebitRejected(context.Background(), paymentID, "INSUFFICIENT_FUNDS")

	// Assert
	if err == nil {
		t.Fatal("expected error when outbox write fails, got nil")
	}

	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusDebiting {
		t.Fatalf("expected status to remain DEBITING after rollback, got: %s", updated.Status)
	}

	if updated.FailureReason != "" {
		t.Fatalf("expected failure reason to remain empty after rollback, got: %s", updated.FailureReason)
	}

	if outbox.createCalls != 1 {
		t.Fatalf("expected one outbox write attempt, got: %d", outbox.createCalls)
	}

	if len(paymentEventPub.failedEvents) != 0 {
		t.Fatalf("expected no failed events after rollback, got: %d", len(paymentEventPub.failedEvents))
	}

	if len(paymentCmdPub.events) != 0 || len(walletCmdPub.events) != 0 || len(gatewayCmdPub.events) != 0 {
		t.Fatal("expected no command publications after rollback")
	}
}

// TestHandleWalletDebited_ShouldBeIdempotent_WhenNotDebiting verifica idempotencia.
func TestHandleWalletDebited_ShouldBeIdempotent_WhenNotDebiting(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})

	// Crear un pago que YA está en CHARGING
	paymentID := domain.PaymentID("pay-already-charging")
	payment := &domain.Payment{
		ID:            paymentID,
		UserID:        "user-123",
		WalletID:      "wallet-456",
		ServiceID:     "service-789",
		AmountMinor:   10000,
		Currency:      "MXN",
		Status:        domain.PaymentStatusCharging, // Ya procesado
		GatewayStatus: domain.GatewayPending,
	}
	repo.Create(context.Background(), payment)

	// Act
	err := svc.HandleWalletDebited(context.Background(), paymentID)

	// Assert
	if err != nil {
		t.Fatalf("expected no error (idempotent), got: %v", err)
	}

	// Verificar que NO se publicó nada
	if len(gatewayCmdPub.events) != 0 {
		t.Errorf("expected 0 gateway commands (idempotent), got: %d", len(gatewayCmdPub.events))
	}
}

func TestHandleWalletDebited_ShouldIgnore_WhenPaymentNotDebiting(t *testing.T) {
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

	paymentID := domain.PaymentID("pay-not-debiting")
	payment := &domain.Payment{
		ID:              paymentID,
		UserID:          "user-123",
		WalletID:        "wallet-456",
		ServiceID:       "service-789",
		AmountMinor:     10000,
		Currency:        "MXN",
		Status:          domain.PaymentStatusSucceeded,
		GatewayStatus:   domain.GatewaySucceeded,
		GatewayChargeID: "ch_done",
	}

	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act
	err := svc.HandleWalletDebited(context.Background(), paymentID)

	// Assert
	if err != nil {
		t.Fatalf("expected no error when payment is not debiting, got: %v", err)
	}

	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusSucceeded {
		t.Fatalf("expected status to remain SUCCEEDED, got: %s", updated.Status)
	}

	if len(gatewayCmdPub.events) != 0 {
		t.Fatalf("expected no gateway commands for non-debiting payment, got: %d", len(gatewayCmdPub.events))
	}

	if len(outbox.events) != 0 {
		t.Fatalf("expected no outbox events for non-debiting payment, got: %d", len(outbox.events))
	}
}

// TestHandleWalletDebitRejected_ShouldTransitionToFailed verifica rechazo.
func TestHandleWalletDebitRejected_ShouldTransitionToFailed(t *testing.T) {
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

	// Crear un pago en estado DEBITING
	paymentID := domain.PaymentID("pay-123")
	payment := &domain.Payment{
		ID:          paymentID,
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
		Status:      domain.PaymentStatusDebiting,
	}
	repo.Create(context.Background(), payment)

	// Act
	err := svc.HandleWalletDebitRejected(context.Background(), paymentID, "INSUFFICIENT_FUNDS")

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	// Verificar que el estado cambió a FAILED
	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusFailed {
		t.Errorf("expected status FAILED, got: %s", updated.Status)
	}

	if updated.FailureReason != "INSUFFICIENT_FUNDS" {
		t.Errorf("expected failure reason INSUFFICIENT_FUNDS, got: %s", updated.FailureReason)
	}

	// Verificar que se publicó PaymentFailed
	if len(paymentEventPub.failedEvents) != 1 {
		t.Fatalf("expected 1 failed event published, got: %d", len(paymentEventPub.failedEvents))
	}

	if len(outbox.events) != 1 {
		t.Fatalf("expected 1 pending outbox event for HandleWalletDebitRejected, got: %d", len(outbox.events))
	}

	evt := paymentEventPub.failedEvents[0]
	if evt.Reason != "INSUFFICIENT_FUNDS" {
		t.Errorf("expected event reason INSUFFICIENT_FUNDS, got: %s", evt.Reason)
	}
}

// TestHandleWalletDebitRejected_ShouldBeIdempotent_WhenAlreadyFailed verifica idempotencia.
func TestHandleWalletDebitRejected_ShouldBeIdempotent_WhenAlreadyFailed(t *testing.T) {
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

	// Crear un pago que YA está en FAILED
	paymentID := domain.PaymentID("pay-already-failed")
	payment := &domain.Payment{
		ID:            paymentID,
		UserID:        "user-123",
		WalletID:      "wallet-456",
		ServiceID:     "service-789",
		AmountMinor:   10000,
		Currency:      "MXN",
		Status:        domain.PaymentStatusFailed, // Ya falló
		FailureReason: "ORIGINAL_REASON",
	}
	repo.Create(context.Background(), payment)

	// Act
	err := svc.HandleWalletDebitRejected(context.Background(), paymentID, "NEW_REASON")

	// Assert
	if err != nil {
		t.Fatalf("expected no error (idempotent), got: %v", err)
	}

	// Verificar que NO se publicó nada
	if len(paymentEventPub.failedEvents) != 0 {
		t.Errorf("expected 0 failed events (idempotent), got: %d", len(paymentEventPub.failedEvents))
	}

	if len(outbox.events) != 0 {
		t.Errorf("expected 0 outbox events (idempotent), got: %d", len(outbox.events))
	}

	// Verificar que el failure reason original no cambió
	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.FailureReason != "ORIGINAL_REASON" {
		t.Errorf("expected reason to remain ORIGINAL_REASON, got: %s", updated.FailureReason)
	}
}

// TestHandleWalletDebitRejected_ShouldIgnore_WhenUnexpectedStatus verifica robustez.
func TestHandleWalletDebitRejected_ShouldIgnore_WhenUnexpectedStatus(t *testing.T) {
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

	// Crear un pago en estado PENDING (no DEBITING)
	paymentID := domain.PaymentID("pay-wrong-state")
	payment := &domain.Payment{
		ID:          paymentID,
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
		Status:      domain.PaymentStatusPending, // Estado inesperado
	}
	repo.Create(context.Background(), payment)

	// Act
	err := svc.HandleWalletDebitRejected(context.Background(), paymentID, "SOME_REASON")

	// Assert
	if err != nil {
		t.Fatalf("expected no error (should ignore), got: %v", err)
	}

	// Verificar que NO se publicó nada
	if len(paymentEventPub.failedEvents) != 0 {
		t.Errorf("expected 0 failed events, got: %d", len(paymentEventPub.failedEvents))
	}

	if len(outbox.events) != 0 {
		t.Errorf("expected 0 outbox events, got: %d", len(outbox.events))
	}

	// Verificar que el estado no cambió
	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusPending {
		t.Errorf("expected status to remain PENDING, got: %s", updated.Status)
	}
}
