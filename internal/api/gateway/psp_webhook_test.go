package gateway

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	ucgateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
)

// mockAdapter para tests del handler HTTP.
type mockAdapter struct {
	handleWebhookCalled bool
	handleWebhookError  error
}

func (m *mockAdapter) HandlePSPWebhook(ctx context.Context, payload ucgateway.PSPWebhook) error {
	m.handleWebhookCalled = true
	return m.handleWebhookError
}

// mockValidator para tests del handler HTTP.
type mockValidator struct {
	validateError error
}

func (m *mockValidator) ValidateSignature(payload []byte, signature string, timestamp string) error {
	return m.validateError
}

// mockLogger para tests.
type mockLogger struct{}

func (m *mockLogger) With(kv ...any) *mockLogger  { return m }
func (m *mockLogger) Info(msg string, kv ...any)  {}
func (m *mockLogger) Error(msg string, kv ...any) {}

func TestWebhookHandler_HandlePSPWebhook_HappyPath(t *testing.T) {
	// Arrange
	adapter := &mockAdapter{}
	validator := &mockValidator{validateError: nil}
	handler := NewWebhookHandler(adapter, validator, &mockLogger{})

	body := `{
		"charge_id": "ch_123",
		"payment_id": "pay123",
		"status": "approved",
		"amount": 150.00,
		"currency": "MXN",
		"event_id": "evt_001",
		"timestamp": "2025-01-05T13:10:00Z"
	}`

	req := httptest.NewRequest("POST", "/gateway/webhook", bytes.NewBufferString(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-PSP-Signature", "valid_signature")
	req.Header.Set("X-PSP-Timestamp", "2025-01-05T13:10:00Z")

	rec := httptest.NewRecorder()

	// Act
	handler.HandlePSPWebhook(rec, req)

	// Assert
	if rec.Code != http.StatusOK {
		t.Errorf("expected status 200, got: %d", rec.Code)
	}

	if !adapter.handleWebhookCalled {
		t.Error("expected adapter.HandlePSPWebhook to be called")
	}
}

func TestWebhookHandler_HandlePSPWebhook_InvalidSignature(t *testing.T) {
	// Arrange
	adapter := &mockAdapter{}
	validator := &mockValidator{validateError: errors.New("webhook signature invalid")}
	handler := NewWebhookHandler(adapter, validator, &mockLogger{})

	body := `{"charge_id": "ch_123", "status": "approved"}`
	req := httptest.NewRequest("POST", "/gateway/webhook", bytes.NewBufferString(body))
	req.Header.Set("X-PSP-Signature", "invalid_signature")

	rec := httptest.NewRecorder()

	// Act
	handler.HandlePSPWebhook(rec, req)

	// Assert
	// Debe responder 200 para evitar reintentos del PSP
	if rec.Code != http.StatusOK {
		t.Errorf("expected status 200 (even with invalid signature), got: %d", rec.Code)
	}

	// Pero NO debe procesar el webhook
	if adapter.handleWebhookCalled {
		t.Error("expected adapter.HandlePSPWebhook NOT to be called with invalid signature")
	}
}

func TestWebhookHandler_HandlePSPWebhook_InvalidJSON(t *testing.T) {
	// Arrange
	adapter := &mockAdapter{}
	validator := &mockValidator{validateError: nil}
	handler := NewWebhookHandler(adapter, validator, &mockLogger{})

	body := `{invalid json`
	req := httptest.NewRequest("POST", "/gateway/webhook", bytes.NewBufferString(body))
	req.Header.Set("X-PSP-Signature", "valid_signature")

	rec := httptest.NewRecorder()

	// Act
	handler.HandlePSPWebhook(rec, req)

	// Assert
	if rec.Code != http.StatusBadRequest {
		t.Errorf("expected status 400, got: %d", rec.Code)
	}

	if adapter.handleWebhookCalled {
		t.Error("expected adapter.HandlePSPWebhook NOT to be called with invalid JSON")
	}
}

func TestWebhookHandler_HandlePSPWebhook_MissingSignature(t *testing.T) {
	// Arrange
	adapter := &mockAdapter{}
	validator := &mockValidator{validateError: errors.New("webhook signature invalid")}
	handler := NewWebhookHandler(adapter, validator, &mockLogger{})

	body := `{"charge_id": "ch_123", "status": "approved"}`
	req := httptest.NewRequest("POST", "/gateway/webhook", bytes.NewBufferString(body))
	// No se setea X-PSP-Signature

	rec := httptest.NewRecorder()

	// Act
	handler.HandlePSPWebhook(rec, req)

	// Assert
	if rec.Code != http.StatusOK {
		t.Errorf("expected status 200, got: %d", rec.Code)
	}

	if adapter.handleWebhookCalled {
		t.Error("expected adapter.HandlePSPWebhook NOT to be called without signature")
	}
}
