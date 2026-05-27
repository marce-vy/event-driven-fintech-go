package gateway

import (
	"context"
	"testing"
)

func TestWebhookProcessor_HandlePSPWebhook_ApprovedStatus(t *testing.T) {
	// Arrange
	publisher := &mockEventPublisher{}
	idempotency := newMockIdempotencyChecker()
	processor := NewDefaultWebhookProcessor(publisher, &mockLogger{}, &mockMetrics{}, idempotency)

	payload := PSPWebhook{
		ChargeID:  "ch_fake_pay123",
		PaymentID: "pay123",
		Status:    "approved",
		EventID:   "evt_001",
		Timestamp: "2025-01-05T13:10:00Z",
	}

	// Act
	err := processor.HandlePSPWebhook(context.Background(), payload)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	// Verificar que se publicó GatewayChargeSucceeded
	if len(publisher.succeededCalls) != 1 {
		t.Fatalf("expected 1 succeeded call, got %d", len(publisher.succeededCalls))
	}

	if len(publisher.failedCalls) != 0 {
		t.Fatalf("expected 0 failed calls, got %d", len(publisher.failedCalls))
	}

	call := publisher.succeededCalls[0]
	if call.PaymentID != "pay123" {
		t.Errorf("expected PaymentID 'pay123', got: %s", call.PaymentID)
	}
	if call.ChargeID != "ch_fake_pay123" {
		t.Errorf("expected ChargeID 'ch_fake_pay123', got: %s", call.ChargeID)
	}
}

func TestWebhookProcessor_HandlePSPWebhook_DeclinedStatus(t *testing.T) {
	// Arrange
	publisher := &mockEventPublisher{}
	idempotency := newMockIdempotencyChecker()
	processor := NewDefaultWebhookProcessor(publisher, &mockLogger{}, &mockMetrics{}, idempotency)

	payload := PSPWebhook{
		ChargeID:  "ch_fake_pay456",
		PaymentID: "pay456",
		Status:    "declined",
		EventID:   "evt_002",
		Timestamp: "2025-01-05T13:15:00Z",
	}

	// Act
	err := processor.HandlePSPWebhook(context.Background(), payload)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	// Verificar que se publicó GatewayChargeFailed
	if len(publisher.failedCalls) != 1 {
		t.Fatalf("expected 1 failed call, got %d", len(publisher.failedCalls))
	}

	if len(publisher.succeededCalls) != 0 {
		t.Fatalf("expected 0 succeeded calls, got %d", len(publisher.succeededCalls))
	}

	call := publisher.failedCalls[0]
	if call.PaymentID != "pay456" {
		t.Errorf("expected PaymentID 'pay456', got: %s", call.PaymentID)
	}
	if call.Reason == "" {
		t.Error("expected non-empty reason")
	}
}

func TestWebhookProcessor_HandlePSPWebhook_Idempotency(t *testing.T) {
	// Arrange
	publisher := &mockEventPublisher{}
	idempotency := newMockIdempotencyChecker()
	processor := NewDefaultWebhookProcessor(publisher, &mockLogger{}, &mockMetrics{}, idempotency)

	payload := PSPWebhook{
		ChargeID:  "ch_fake_pay789",
		PaymentID: "pay789",
		Status:    "approved",
		EventID:   "evt_duplicate",
		Timestamp: "2025-01-05T13:20:00Z",
	}

	// Act: procesar dos veces el mismo webhook
	err1 := processor.HandlePSPWebhook(context.Background(), payload)
	err2 := processor.HandlePSPWebhook(context.Background(), payload)

	// Assert
	if err1 != nil {
		t.Fatalf("expected no error on first call, got: %v", err1)
	}
	if err2 != nil {
		t.Fatalf("expected no error on second call (idempotent), got: %v", err2)
	}

	// Debe publicar solo 1 evento (el primero)
	if len(publisher.succeededCalls) != 1 {
		t.Errorf("expected 1 succeeded call (idempotent), got %d", len(publisher.succeededCalls))
	}
}

func TestWebhookProcessor_HandlePSPWebhook_PendingStatus(t *testing.T) {
	// Arrange
	publisher := &mockEventPublisher{}
	idempotency := newMockIdempotencyChecker()
	processor := NewDefaultWebhookProcessor(publisher, &mockLogger{}, &mockMetrics{}, idempotency)

	payload := PSPWebhook{
		ChargeID:  "ch_fake_pay999",
		PaymentID: "pay999",
		Status:    "pending_review",
		EventID:   "evt_pending",
		Timestamp: "2025-01-05T13:25:00Z",
	}

	// Act
	err := processor.HandlePSPWebhook(context.Background(), payload)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	// No debe publicar ningún evento (aún pendiente)
	if len(publisher.succeededCalls) != 0 || len(publisher.failedCalls) != 0 {
		t.Errorf("expected 0 published events for pending status, got %d succeeded + %d failed",
			len(publisher.succeededCalls), len(publisher.failedCalls))
	}
}

func TestNormalizeStatus(t *testing.T) {
	testCases := []struct {
		pspStatus      string
		expectedResult string
	}{
		{"approved", "succeeded"},
		{"authorized", "succeeded"},
		{"succeeded", "succeeded"},
		{"declined", "failed"},
		{"error", "failed"},
		{"rejected", "failed"},
		{"pending", "pending"},
		{"pending_review", "pending"},
		{"unknown_status", "unknown"},
	}

	for _, tc := range testCases {
		t.Run(tc.pspStatus, func(t *testing.T) {
			result := normalizeStatus(tc.pspStatus)
			if result != tc.expectedResult {
				t.Errorf("normalizeStatus(%s) = %s, expected %s",
					tc.pspStatus, result, tc.expectedResult)
			}
		})
	}
}
