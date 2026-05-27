package e2e

import (
	"context"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

// TestPaymentHappyPath_E2E valida el flujo completo de un pago exitoso
// según la especificación del README sección 6.1 "Ruta Feliz — Pago exitoso".
//
// Flujo esperado:
// 1. POST /payments → crea payment con status=PENDING
// 2. Saga asíncrona (ejecutada síncronamente en el bus in-memory):
//   - PaymentRequested → status=DEBITING
//   - WalletDebitRequested → debita wallet
//   - WalletDebited → status=CHARGING
//   - GatewayChargeRequested → llama PSP fake
//   - GatewayChargeSucceeded → status=SUCCEEDED
//
// 3. GET /payments/{id} → verifica status=SUCCEEDED
func TestPaymentHappyPath_E2E(t *testing.T) {

	env := setupTestEnvironment(t)
	defer env.Cleanup()

	walletID := "wallet-happy-path"

	wallet := NewWalletBuilder().
		WithID(walletID).
		WithUserID("user-happy").
		WithBalance(testAmountMXN1000).
		Build()

	env.SeedWallet(wallet)

	// ACT
	paymentReq := NewPaymentRequest(walletID, testAmountMXN500)
	paymentID := postPayment(t, env.Server, paymentReq)

	// La saga se ejecuta síncronamente (EventBus in-memory)
	// Al retornar el POST, la saga ya terminó

	payment := getPayment(t, env.Server, paymentID)

	// ASSERT
	assertPaymentSucceeded(t, payment, testAmountMXN500)

	t.Run("gateway charge_id has expected format", func(t *testing.T) {
		expectedChargeID := "ch_fake_" + paymentID
		if payment.GatewayChargeID != expectedChargeID {
			t.Errorf("expected charge_id %s, got %s", expectedChargeID, payment.GatewayChargeID)
		}
	})

	t.Run("wallet was debited correctly", func(t *testing.T) {
		expectedBalance := int64(testAmountMXN1000 - testAmountMXN500)
		assertWalletBalance(t, env, domain.WalletID(walletID), expectedBalance)
	})

	t.Run("payment persisted in DB with correct state", func(t *testing.T) {
		dbPayment, err := env.App.PaymentRepo().GetByID(context.Background(), domain.PaymentID(paymentID))
		if err != nil {
			t.Fatalf("failed to get payment from DB: %v", err)
		}

		if dbPayment.Status != domain.PaymentStatusSucceeded {
			t.Errorf("expected DB status SUCCEEDED, got %s", dbPayment.Status)
		}

		if dbPayment.GatewayStatus != domain.GatewaySucceeded {
			t.Errorf("expected DB gateway_status SUCCEEDED, got %s", dbPayment.GatewayStatus)
		}
	})

	t.Run("pending outbox events were created", func(t *testing.T) {
		if len(env.exec.paymentOutbox) == 0 {
			t.Fatal("expected payment outbox events to be created")
		}

		if len(env.exec.walletOutbox) == 0 {
			t.Fatal("expected wallet outbox events to be created")
		}

		if !env.exec.hasPaymentOutboxEvent(paymentID, "PaymentCompleted") {
			t.Errorf("expected PaymentCompleted outbox event for %s", paymentID)
		}

		if !env.exec.hasWalletOutboxEvent(paymentID, "WalletDebited") {
			t.Errorf("expected WalletDebited outbox event for %s", paymentID)
		}
	})
}

// TestPaymentInsufficientFunds_E2E valida el flujo cuando la wallet no tiene saldo suficiente.
// Según README sección 6.2 "Saldo insuficiente — Rechazo inmediato".
//
// Flujo esperado:
// 1. POST /payments → crea payment con status=PENDING
// 2. Saga asíncrona:
//   - PaymentRequested → status=DEBITING
//   - WalletDebitRequested → rechaza por saldo insuficiente
//   - WalletDebitRejected → status=FAILED, failure_reason=INSUFFICIENT_FUNDS
//
// 3. GET /payments/{id} → verifica status=FAILED
func TestPaymentInsufficientFunds_E2E(t *testing.T) {
	// ARRANGE
	env := setupTestEnvironment(t)
	defer env.Cleanup()

	walletID := "wallet-insufficient"
	wallet := NewWalletBuilder().
		WithID(walletID).
		WithUserID("user-insufficient").
		WithBalance(testAmountMXN100).
		Build()
	env.SeedWallet(wallet)

	// ACT
	paymentReq := NewPaymentRequest(walletID, testAmountMXN500)
	paymentID := postPayment(t, env.Server, paymentReq)
	payment := getPayment(t, env.Server, paymentID)

	// ASSERT
	assertPaymentFailed(t, payment)

	t.Run("wallet balance unchanged", func(t *testing.T) {
		assertWalletBalance(t, env, domain.WalletID(walletID), testAmountMXN100)
	})

	t.Run("failure outbox event was created", func(t *testing.T) {
		if len(env.exec.walletOutbox) != 0 {
			t.Fatalf("expected no wallet outbox events, got %d", len(env.exec.walletOutbox))
		}

		if len(env.exec.paymentOutbox) == 0 {
			t.Fatal("expected payment outbox events to be created")
		}

		if !env.exec.hasPaymentOutboxEvent(paymentID, "PaymentFailed") {
			t.Errorf("expected PaymentFailed outbox event for %s", paymentID)
		}
	})
}

// TestPaymentWithInvalidWallet_E2E valida el comportamiento cuando la wallet no existe.
func TestPaymentWithInvalidWallet_E2E(t *testing.T) {
	// ARRANGE
	env := setupTestEnvironment(t)
	defer env.Cleanup()

	// No seed de wallet → la wallet no existe

	// ACT
	paymentReq := NewPaymentRequest("wallet-nonexistent", testAmountMXN100)
	paymentID := postPayment(t, env.Server, paymentReq)
	payment := getPayment(t, env.Server, paymentID)

	// ASSERT
	t.Run("payment fails due to wallet not found", func(t *testing.T) {
		if payment.Status == "SUCCEEDED" {
			t.Errorf("payment should not succeed with invalid wallet")
		}
	})
}

// TestMultipleConcurrentPayments_E2E valida que dos pagos sobre la misma wallet
// terminan con un éxito y un rechazo por saldo insuficiente.
func TestMultipleConcurrentPayments_E2E(t *testing.T) {
	// ARRANGE
	env := setupTestEnvironment(t)
	defer env.Cleanup()

	walletID := "wallet-concurrent"
	wallet := NewWalletBuilder().
		WithID(walletID).
		WithUserID("user-concurrent").
		WithBalance(testAmountMXN600).
		Build()
	env.SeedWallet(wallet)

	// ACT - Crear dos pagos sobre la misma wallet
	paymentReq := NewPaymentRequest(walletID, testAmountMXN500)
	paymentID1 := postPayment(t, env.Server, paymentReq)
	paymentID2 := postPayment(t, env.Server, paymentReq)
	paymentIDs := []string{paymentID1, paymentID2}

	// ASSERT - Obtener estado final de ambos pagos
	var successCount, failedCount int
	for _, paymentID := range paymentIDs {
		payment := getPayment(t, env.Server, paymentID)
		if payment.Status == "SUCCEEDED" {
			successCount++
		} else if payment.Status == "FAILED" {
			failedCount++
		}
	}

	t.Run("exactly one payment succeeds", func(t *testing.T) {
		if successCount != 1 {
			t.Errorf("expected 1 successful payment, got %d", successCount)
		}
	})

	t.Run("exactly one payment fails due to insufficient funds", func(t *testing.T) {
		if failedCount != 1 {
			t.Errorf("expected 1 failed payment, got %d", failedCount)
		}
	})

	t.Run("wallet balance is correctly decremented", func(t *testing.T) {
		expectedBalance := int64(testAmountMXN100) // 600 - 500 = 100
		assertWalletBalance(t, env, domain.WalletID(walletID), expectedBalance)
	})
}
