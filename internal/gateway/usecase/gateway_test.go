package gateway

import (
	"context"
	"errors"
	"testing"
)

// TestAdapter_HandleChargeRequested_HappyPath verifica el flujo feliz completo.
func TestAdapter_HandleChargeRequested_HappyPath(t *testing.T) {
	// Arrange
	pspClient := &mockPSPClient{
		result: &ChargeResult{
			ChargeID: "ch_fake_pay123",
			Status:   "pending",
		},
	}
	publisher := &mockEventPublisher{}
	adapter := NewGateway(pspClient, publisher, &mockLogger{}, &mockMetrics{})

	evt := ChargeRequested{
		PaymentID:      "pay123",
		Amount:         15000,
		Currency:       "MXN",
		Description:    "Pago servicio X",
		IdempotencyKey: "pay123",
	}

	// Act
	err := adapter.HandleChargeRequested(context.Background(), evt)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	// Verificar que se publicó el evento de éxito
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

// TestAdapter_HandleChargeRequested_PSPError verifica el manejo de errores del PSP.
func TestAdapter_HandleChargeRequested_PSPError(t *testing.T) {
	// Arrange
	pspClient := &mockPSPClient{
		err: errors.New("PSP connection timeout"),
	}
	publisher := &mockEventPublisher{}
	adapter := NewGateway(pspClient, publisher, &mockLogger{}, &mockMetrics{})

	evt := ChargeRequested{
		PaymentID: "pay456",
		Amount:    10000,
		Currency:  "MXN",
	}

	// Act
	err := adapter.HandleChargeRequested(context.Background(), evt)

	// Assert
	if err != nil {
		t.Fatalf("expected no error from handler (error should be published), got: %v", err)
	}

	// Verificar que se publicó el evento de fallo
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

// TestAdapter_HandleChargeRequested_BuildsCorrectPSPRequest verifica la construcción del request al PSP.
func TestAdapter_HandleChargeRequested_BuildsCorrectPSPRequest(t *testing.T) {
	// Arrange
	var capturedRequest ChargeRequest
	pspClient := &mockPSPClient{
		interceptor: func(ctx context.Context, req ChargeRequest) (*ChargeResult, error) {
			capturedRequest = req
			return &ChargeResult{ChargeID: "ch_123", Status: "pending"}, nil
		},
	}

	publisher := &mockEventPublisher{}
	adapter := NewGateway(pspClient, publisher, &mockLogger{}, &mockMetrics{})

	evt := ChargeRequested{
		PaymentID:      "pay789",
		Amount:         25000,
		Currency:       "ARS",
		Description:    "Pago custom",
		ServiceID:      "svc-abc",
		IdempotencyKey: "custom-key",
	}

	// Act
	_ = adapter.HandleChargeRequested(context.Background(), evt)

	// Assert
	if capturedRequest.PaymentID != "pay789" {
		t.Errorf("expected PaymentID 'pay789', got: %s", capturedRequest.PaymentID)
	}
	if capturedRequest.Amount != 25000 {
		t.Errorf("expected Amount 25000, got: %d", capturedRequest.Amount)
	}
	if capturedRequest.Currency != "ARS" {
		t.Errorf("expected Currency 'ARS', got: %s", capturedRequest.Currency)
	}
	if capturedRequest.Description != "Pago custom" {
		t.Errorf("expected Description 'Pago custom', got: %s", capturedRequest.Description)
	}
	if capturedRequest.IdempotencyKey != "custom-key" {
		t.Errorf("expected IdempotencyKey 'custom-key', got: %s", capturedRequest.IdempotencyKey)
	}
	if capturedRequest.CallbackURL == "" {
		t.Error("expected non-empty CallbackURL")
	}
}

// TestAdapter_HandleChargeRequested_DefaultDescription verifica la generación de descripción por defecto.
func TestAdapter_HandleChargeRequested_DefaultDescription(t *testing.T) {
	testCases := []struct {
		name               string
		evt                ChargeRequested
		expectedDescPrefix string
	}{
		{
			name: "with service_id",
			evt: ChargeRequested{
				PaymentID: "pay1",
				Amount:    1000,
				Currency:  "MXN",
				ServiceID: "svc-123",
			},
			expectedDescPrefix: "Pago servicio svc-123",
		},
		{
			name: "without service_id",
			evt: ChargeRequested{
				PaymentID: "pay2",
				Amount:    1000,
				Currency:  "MXN",
			},
			expectedDescPrefix: "Pago de servicio",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Arrange
			var capturedRequest ChargeRequest
			pspClient := &mockPSPClient{
				interceptor: func(ctx context.Context, req ChargeRequest) (*ChargeResult, error) {
					capturedRequest = req
					return &ChargeResult{ChargeID: "ch_123", Status: "pending"}, nil
				},
			}

			publisher := &mockEventPublisher{}
			adapter := NewGateway(pspClient, publisher, &mockLogger{}, &mockMetrics{})

			// Act
			_ = adapter.HandleChargeRequested(context.Background(), tc.evt)

			// Assert
			if capturedRequest.Description != tc.expectedDescPrefix {
				t.Errorf("expected Description '%s', got: %s", tc.expectedDescPrefix, capturedRequest.Description)
			}
		})
	}
}

// TestAdapter_HandleChargeRequested_DefaultIdempotencyKey verifica el uso del payment_id como clave por defecto.
func TestAdapter_HandleChargeRequested_DefaultIdempotencyKey(t *testing.T) {
	// Arrange
	var capturedRequest ChargeRequest
	pspClient := &mockPSPClient{
		interceptor: func(ctx context.Context, req ChargeRequest) (*ChargeResult, error) {
			capturedRequest = req
			return &ChargeResult{ChargeID: "ch_123", Status: "pending"}, nil
		},
	}

	publisher := &mockEventPublisher{}
	adapter := NewGateway(pspClient, publisher, &mockLogger{}, &mockMetrics{})

	evt := ChargeRequested{
		PaymentID: "pay999",
		Amount:    1000,
		Currency:  "MXN",
		// IdempotencyKey vacío -> debe usar PaymentID
	}

	// Act
	_ = adapter.HandleChargeRequested(context.Background(), evt)

	// Assert
	if capturedRequest.IdempotencyKey != "pay999" {
		t.Errorf("expected IdempotencyKey to default to PaymentID 'pay999', got: %s", capturedRequest.IdempotencyKey)
	}
}

// mockPSPClient simula un PSP para tests.
type mockPSPClient struct {
	result      *ChargeResult
	err         error
	interceptor func(ctx context.Context, req ChargeRequest) (*ChargeResult, error)
}

func (m *mockPSPClient) CreateCharge(ctx context.Context, req ChargeRequest) (*ChargeResult, error) {
	if m.interceptor != nil {
		return m.interceptor(ctx, req)
	}
	if m.err != nil {
		return nil, m.err
	}
	return m.result, nil
}

// mockEventPublisher captura los eventos publicados usando métodos específicos.
type mockEventPublisher struct {
	succeededCalls []ChargeSucceeded
	failedCalls    []ChargeFailed
}

func (m *mockEventPublisher) PublishChargeSucceeded(ctx context.Context, evt ChargeSucceeded) error {
	m.succeededCalls = append(m.succeededCalls, evt)
	return nil
}

func (m *mockEventPublisher) PublishChargeFailed(ctx context.Context, evt ChargeFailed) error {
	m.failedCalls = append(m.failedCalls, evt)
	return nil
}

// mockLogger no-op para tests.
type mockLogger struct{}

func (m *mockLogger) With(kv ...any) Logger       { return m }
func (m *mockLogger) Info(msg string, kv ...any)  {}
func (m *mockLogger) Error(msg string, kv ...any) {}

// mockMetrics no-op para tests.
type mockMetrics struct{}

func (m *mockMetrics) IncCounter(name string, tags map[string]string, delta float64)       {}
func (m *mockMetrics) ObserveHistogram(name string, tags map[string]string, value float64) {}
