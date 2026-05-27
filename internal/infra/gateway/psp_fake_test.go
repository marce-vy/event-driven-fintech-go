package gateway

import (
	"context"
	"errors"
	"strings"
	"testing"

	ucgateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
)

func TestFakePSP_CreateCharge_HappyPath(t *testing.T) {
	// Arrange
	psp := NewFakePSP()
	ctx := context.Background()
	req := ucgateway.ChargeRequest{
		PaymentID:      "pay-123",
		Amount:         15000, // 150.00 MXN
		Currency:       "MXN",
		Description:    "Pago servicio X",
		IdempotencyKey: "pay-123",
		CallbackURL:    "https://mi-api/psp/webhook",
	}

	// Act
	result, err := psp.CreateCharge(ctx, req)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if result == nil {
		t.Fatal("expected result, got nil")
	}
	if result.ChargeID == "" {
		t.Error("expected non-empty ChargeID")
	}
	if !strings.HasPrefix(result.ChargeID, "ch_") {
		t.Errorf("expected ChargeID to start with 'ch_', got: %s", result.ChargeID)
	}
	if result.Status != "pending" {
		t.Errorf("expected status 'pending', got: %s", result.Status)
	}
}

func TestFakePSP_CreateCharge_InvalidAmount(t *testing.T) {
	// Arrange
	psp := NewFakePSP()
	ctx := context.Background()
	req := ucgateway.ChargeRequest{
		PaymentID: "pay-123",
		Amount:    0, // monto inválido
		Currency:  "MXN",
	}

	// Act
	result, err := psp.CreateCharge(ctx, req)

	// Assert
	if err == nil {
		t.Fatal("expected error for invalid amount, got nil")
	}
	if !errtax.IsPoison(err) {
		t.Fatalf("expected poison error, got: %v", err)
	}
	if result != nil {
		t.Errorf("expected nil result on error, got: %v", result)
	}
}

func TestFakePSP_CreateCharge_RespectsContext(t *testing.T) {
	// Arrange
	psp := NewFakePSP()
	psp.Latency = 100 // ms simulada
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancelar inmediatamente
	req := ucgateway.ChargeRequest{
		PaymentID: "pay-123",
		Amount:    15000,
		Currency:  "MXN",
	}

	// Act
	result, err := psp.CreateCharge(ctx, req)

	// Assert
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got: %v", err)
	}
	if !errtax.IsRetryable(err) {
		t.Errorf("expected retryable cancellation error, got: %v", err)
	}
	if result != nil {
		t.Errorf("expected nil result on canceled context, got: %v", result)
	}
}

func TestFakePSP_CreateCharge_GeneratesDeterministicChargeID(t *testing.T) {
	// Arrange
	psp := NewFakePSP()
	ctx := context.Background()
	req := ucgateway.ChargeRequest{
		PaymentID: "pay-abc",
		Amount:    10000,
		Currency:  "MXN",
	}

	// Act
	result1, _ := psp.CreateCharge(ctx, req)
	result2, _ := psp.CreateCharge(ctx, req)

	// Assert - debe generar el mismo charge_id para el mismo payment_id (idempotencia simulada)
	if result1.ChargeID != result2.ChargeID {
		t.Errorf("expected deterministic ChargeID, got %s and %s", result1.ChargeID, result2.ChargeID)
	}
}
