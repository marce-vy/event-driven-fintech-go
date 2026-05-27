package payments

import (
	"context"
	"errors"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

// ========================================
// Tests de HandleGatewayChargeSucceeded
// ========================================

func TestHandleGatewayChargeSucceeded_HappyPath(t *testing.T) {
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

	// Crear un pago en estado CHARGING (pre-condición del flujo)
	paymentID := domain.PaymentID("pay-charge-ok")
	payment := &domain.Payment{
		ID:            paymentID,
		UserID:        "user-123",
		WalletID:      "wallet-123",
		ServiceID:     "svc-abc",
		AmountMinor:   15000,
		Currency:      "MXN",
		Status:        domain.PaymentStatusCharging,
		GatewayStatus: domain.GatewayPending,
		RetryCount:    0,
	}

	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act: simular que Gateway Adapter publicó GatewayChargeSucceeded
	err := svc.HandleGatewayChargeSucceeded(context.Background(), paymentID, "ch_fake_12345")

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	// Verificar que el payment se actualizó a SUCCEEDED
	updated, err := repo.GetByID(context.Background(), paymentID)
	if err != nil {
		t.Fatalf("failed to get updated payment: %v", err)
	}

	if updated.Status != domain.PaymentStatusSucceeded {
		t.Errorf("expected status SUCCEEDED, got: %s", updated.Status)
	}
	if updated.GatewayStatus != domain.GatewaySucceeded {
		t.Errorf("expected gateway_status SUCCEEDED, got: %s", updated.GatewayStatus)
	}
	if updated.GatewayChargeID != "ch_fake_12345" {
		t.Errorf("expected gateway_charge_id 'ch_fake_12345', got: %s", updated.GatewayChargeID)
	}

	// Verificar que se publicó PaymentCompleted
	if len(paymentEventPub.completedEvents) != 1 {
		t.Fatalf("expected 1 completed event, got %d", len(paymentEventPub.completedEvents))
	}

	if len(outbox.events) != 1 {
		t.Fatalf("expected 1 pending outbox event for HandleGatewayChargeSucceeded, got: %d", len(outbox.events))
	}

	evt := paymentEventPub.completedEvents[0]
	if evt.PaymentID != string(paymentID) {
		t.Errorf("expected payment_id '%s', got: %s", paymentID, evt.PaymentID)
	}
	if evt.ChargeID != "ch_fake_12345" {
		t.Errorf("expected charge_id 'ch_fake_12345', got: %s", evt.ChargeID)
	}
}

func TestHandleGatewayChargeSucceeded_IdempotenceCheck(t *testing.T) {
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

	// Crear un pago YA en estado SUCCEEDED
	paymentID := domain.PaymentID("pay-already-done")
	payment := &domain.Payment{
		ID:              paymentID,
		UserID:          "user-123",
		WalletID:        "wallet-123",
		AmountMinor:     10000,
		Currency:        "MXN",
		Status:          domain.PaymentStatusSucceeded, // YA completado
		GatewayStatus:   domain.GatewaySucceeded,
		GatewayChargeID: "ch_original",
	}
	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act: intentar procesar nuevamente GatewayChargeSucceeded
	err := svc.HandleGatewayChargeSucceeded(context.Background(), paymentID, "ch_duplicate")

	// Assert: no debe fallar, solo debe ignorar (idempotencia)
	if err != nil {
		t.Fatalf("expected no error on idempotent call, got: %v", err)
	}

	// Verificar que NO se publicó nada
	if len(paymentEventPub.completedEvents) != 0 {
		t.Errorf("expected 0 completed events (idempotent), got %d", len(paymentEventPub.completedEvents))
	}

	if len(outbox.events) != 0 {
		t.Errorf("expected 0 outbox events (idempotent), got %d", len(outbox.events))
	}

	// Verificar que el charge_id original no cambió
	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.GatewayChargeID != "ch_original" {
		t.Errorf("expected charge_id to remain 'ch_original', got: %s", updated.GatewayChargeID)
	}
}

func TestHandleGatewayChargeSucceeded_PaymentNotFound(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})

	// Act: intentar procesar un payment_id que no existe
	err := svc.HandleGatewayChargeSucceeded(context.Background(), "pay-nonexistent", "ch_123")

	// Assert: debe retornar error
	if err == nil {
		t.Error("expected error for nonexistent payment, got nil")
	}
}

func TestHandleGatewayChargeSucceeded_ShouldIgnore_WhenUnexpectedStatus(t *testing.T) {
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

	// Crear un pago en estado PENDING (no esperado para HandleGatewayChargeSucceeded)
	paymentID := domain.PaymentID("pay-wrong-state")
	payment := &domain.Payment{
		ID:          paymentID,
		UserID:      "user-123",
		WalletID:    "wallet-123",
		AmountMinor: 10000,
		Currency:    "MXN",
		Status:      domain.PaymentStatusPending, // Estado inesperado
	}
	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act: intentar procesar el evento
	err := svc.HandleGatewayChargeSucceeded(context.Background(), paymentID, "ch_123")

	// Assert: debe ignorar sin error (loguea pero no falla)
	if err != nil {
		t.Errorf("expected no error when ignoring unexpected status, got: %v", err)
	}

	// Verificar que NO se publicó nada
	if len(paymentEventPub.completedEvents) != 0 {
		t.Errorf("expected 0 events, got %d", len(paymentEventPub.completedEvents))
	}

	if len(outbox.events) != 0 {
		t.Errorf("expected 0 outbox events, got %d", len(outbox.events))
	}

	// Verificar que el estado NO cambió
	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusPending {
		t.Errorf("expected status to remain PENDING, got: %s", updated.Status)
	}
}

func TestHandleGatewayChargeSucceeded_ShouldRollbackWhenOutboxWriteFails(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	outbox := &mockPaymentOutboxWriter{failErr: errors.New("outbox unavailable")}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})
	svc.txm = &mockPaymentTxManager{
		repo:   repo,
		outbox: outbox,
	}

	paymentID := domain.PaymentID("pay-123")
	payment := &domain.Payment{
		ID:            paymentID,
		UserID:        "user-123",
		WalletID:      "wallet-123",
		ServiceID:     "svc-abc",
		AmountMinor:   15000,
		Currency:      "MXN",
		Status:        domain.PaymentStatusCharging,
		GatewayStatus: domain.GatewayPending,
		RetryCount:    0,
	}

	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act
	err := svc.HandleGatewayChargeSucceeded(context.Background(), paymentID, "ch_fake_12345")

	// Assert
	if err == nil {
		t.Fatal("expected error when outbox write fails, got nil")
	}

	updated, err := repo.GetByID(context.Background(), paymentID)
	if err != nil {
		t.Fatalf("failed to get updated payment: %v", err)
	}

	if updated.Status != domain.PaymentStatusCharging {
		t.Fatalf("expected status to remain CHARGING after rollback, got: %s", updated.Status)
	}

	if updated.GatewayStatus != domain.GatewayPending {
		t.Fatalf("expected gateway status to remain PENDING after rollback, got: %s", updated.GatewayStatus)
	}

	if updated.GatewayChargeID != "" {
		t.Fatalf("expected gateway charge id to remain empty after rollback, got: %s", updated.GatewayChargeID)
	}

	if len(paymentEventPub.completedEvents) != 0 {
		t.Fatalf("expected no completed events after rollback, got: %d", len(paymentEventPub.completedEvents))
	}

	if outbox.createCalls != 1 {
		t.Fatalf("expected one outbox write attempt, got: %d", outbox.createCalls)
	}
}

// ========================================
// Tests de HandleGatewayChargeFailed
// ========================================

func TestHandleGatewayChargeFailed_HappyPath(t *testing.T) {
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

	// Crear un pago en estado CHARGING (pre-condición del flujo)
	paymentID := domain.PaymentID("pay-charge-failed")
	payment := &domain.Payment{
		ID:            paymentID,
		UserID:        "user-123",
		WalletID:      "wallet-123",
		ServiceID:     "svc-abc",
		AmountMinor:   15000,
		Currency:      "MXN",
		Status:        domain.PaymentStatusCharging,
		GatewayStatus: domain.GatewayPending,
	}
	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act: simular que Gateway Adapter publicó GatewayChargeFailed
	err := svc.HandleGatewayChargeFailed(context.Background(), paymentID, "INSUFFICIENT_FUNDS")

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	// Verificar que el payment se actualizó a FAILED
	updated, err := repo.GetByID(context.Background(), paymentID)
	if err != nil {
		t.Fatalf("failed to get updated payment: %v", err)
	}

	if updated.Status != domain.PaymentStatusFailed {
		t.Errorf("expected status FAILED, got: %s", updated.Status)
	}
	if updated.GatewayStatus != domain.GatewayFailed {
		t.Errorf("expected gateway_status FAILED, got: %s", updated.GatewayStatus)
	}
	if updated.FailureReason != "INSUFFICIENT_FUNDS" {
		t.Errorf("expected failure_reason 'INSUFFICIENT_FUNDS', got: %s", updated.FailureReason)
	}

	// Verificar que se publicó PaymentFailed
	if len(paymentEventPub.failedEvents) != 1 {
		t.Fatalf("expected 1 failed event, got %d", len(paymentEventPub.failedEvents))
	}

	if len(outbox.events) != 1 {
		t.Fatalf("expected 1 pending outbox event for HandleGatewayChargeFailed, got: %d", len(outbox.events))
	}

	evt := paymentEventPub.failedEvents[0]
	if evt.PaymentID != string(paymentID) {
		t.Errorf("expected payment_id '%s', got: %s", paymentID, evt.PaymentID)
	}
	if evt.Reason != "INSUFFICIENT_FUNDS" {
		t.Errorf("expected reason 'INSUFFICIENT_FUNDS', got: %s", evt.Reason)
	}
}

func TestHandleGatewayChargeFailed_IdempotenceCheck(t *testing.T) {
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

	// Crear un pago YA en estado FAILED
	paymentID := domain.PaymentID("pay-already-failed")
	payment := &domain.Payment{
		ID:            paymentID,
		UserID:        "user-123",
		WalletID:      "wallet-123",
		AmountMinor:   10000,
		Currency:      "MXN",
		Status:        domain.PaymentStatusFailed, // YA fallido
		GatewayStatus: domain.GatewayFailed,
		FailureReason: "ORIGINAL_REASON",
	}
	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act: intentar procesar nuevamente GatewayChargeFailed
	err := svc.HandleGatewayChargeFailed(context.Background(), paymentID, "DUPLICATE_REASON")

	// Assert: no debe fallar, solo debe ignorar (idempotencia)
	if err != nil {
		t.Fatalf("expected no error on idempotent call, got: %v", err)
	}

	// Verificar que NO se publicó nada
	if len(paymentEventPub.failedEvents) != 0 {
		t.Errorf("expected 0 failed events (idempotent), got %d", len(paymentEventPub.failedEvents))
	}

	if len(outbox.events) != 0 {
		t.Errorf("expected 0 outbox events (idempotent), got %d", len(outbox.events))
	}

	// Verificar que el failure_reason original no cambió
	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.FailureReason != "ORIGINAL_REASON" {
		t.Errorf("expected failure_reason to remain 'ORIGINAL_REASON', got: %s", updated.FailureReason)
	}
}

func TestHandleGatewayChargeFailed_PaymentNotFound(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})

	// Act: intentar procesar un payment_id que no existe
	err := svc.HandleGatewayChargeFailed(context.Background(), "pay-nonexistent", "FRAUD")

	// Assert: debe retornar error
	if err == nil {
		t.Error("expected error for nonexistent payment, got nil")
	}
}

func TestHandleGatewayChargeFailed_ShouldIgnore_WhenUnexpectedStatus(t *testing.T) {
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

	// Crear un pago en estado SUCCEEDED (no esperado para HandleGatewayChargeFailed)
	paymentID := domain.PaymentID("pay-wrong-state-2")
	payment := &domain.Payment{
		ID:              paymentID,
		UserID:          "user-123",
		WalletID:        "wallet-123",
		AmountMinor:     10000,
		Currency:        "MXN",
		Status:          domain.PaymentStatusSucceeded, // Estado inesperado
		GatewayChargeID: "ch_123",
	}
	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act: intentar procesar el evento
	err := svc.HandleGatewayChargeFailed(context.Background(), paymentID, "FRAUD")

	// Assert: debe ignorar sin error (loguea pero no falla)
	if err != nil {
		t.Errorf("expected no error when ignoring unexpected status, got: %v", err)
	}

	// Verificar que NO se publicó nada
	if len(paymentEventPub.failedEvents) != 0 {
		t.Errorf("expected 0 events, got %d", len(paymentEventPub.failedEvents))
	}

	if len(outbox.events) != 0 {
		t.Errorf("expected 0 outbox events, got %d", len(outbox.events))
	}

	// Verificar que el estado NO cambió
	updated, _ := repo.GetByID(context.Background(), paymentID)
	if updated.Status != domain.PaymentStatusSucceeded {
		t.Errorf("expected status to remain SUCCEEDED, got: %s", updated.Status)
	}
}

func TestHandleGatewayChargeFailed_ShouldRollbackWhenOutboxWriteFails(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	outbox := &mockPaymentOutboxWriter{failErr: errors.New("outbox unavailable")}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})
	svc.txm = &mockPaymentTxManager{
		repo:   repo,
		outbox: outbox,
	}

	paymentID := domain.PaymentID("pay-gateway-failed")
	payment := &domain.Payment{
		ID:            paymentID,
		UserID:        "user-123",
		WalletID:      "wallet-123",
		ServiceID:     "svc-abc",
		AmountMinor:   15000,
		Currency:      "MXN",
		Status:        domain.PaymentStatusCharging,
		GatewayStatus: domain.GatewayPending,
	}

	if err := repo.Create(context.Background(), payment); err != nil {
		t.Fatalf("failed to create payment: %v", err)
	}

	// Act
	err := svc.HandleGatewayChargeFailed(context.Background(), paymentID, "INSUFFICIENT_FUNDS")

	// Assert
	if err == nil {
		t.Fatal("expected error when outbox write fails, got nil")
	}

	updated, err := repo.GetByID(context.Background(), paymentID)
	if err != nil {
		t.Fatalf("failed to get updated payment: %v", err)
	}

	if updated.Status != domain.PaymentStatusCharging {
		t.Fatalf("expected status to remain CHARGING after rollback, got: %s", updated.Status)
	}

	if updated.GatewayStatus != domain.GatewayPending {
		t.Fatalf("expected gateway status to remain PENDING after rollback, got: %s", updated.GatewayStatus)
	}

	if updated.FailureReason != "" {
		t.Fatalf("expected failure reason to remain empty after rollback, got: %s", updated.FailureReason)
	}

	if len(paymentEventPub.failedEvents) != 0 {
		t.Fatalf("expected no failed events after rollback, got: %d", len(paymentEventPub.failedEvents))
	}

	if outbox.createCalls != 1 {
		t.Fatalf("expected one outbox write attempt, got: %d", outbox.createCalls)
	}
}
