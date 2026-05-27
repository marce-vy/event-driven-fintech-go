package gateway

import (
	"testing"
	"time"
)

func TestMockWebhookValidator_ValidSignature(t *testing.T) {
	// Arrange
	validator := NewMockWebhookValidator()
	payload := []byte(`{"charge_id": "ch_123", "status": "approved"}`)
	signature := "valid_signature_123"
	timestamp := time.Now().Format(time.RFC3339)

	// Act
	err := validator.ValidateSignature(payload, signature, timestamp)

	// Assert
	if err != nil {
		t.Errorf("expected no error for valid signature, got: %v", err)
	}
}

func TestMockWebhookValidator_InvalidSignature(t *testing.T) {
	// Arrange
	validator := NewMockWebhookValidator()
	validator.ValidSignature = false // simular firma inválida

	payload := []byte(`{"charge_id": "ch_123"}`)
	signature := "invalid_signature"
	timestamp := time.Now().Format(time.RFC3339)

	// Act
	err := validator.ValidateSignature(payload, signature, timestamp)

	// Assert
	if err == nil {
		t.Error("expected error for invalid signature, got nil")
	}
	if err.Error() != "webhook signature invalid" {
		t.Errorf("expected 'webhook signature invalid', got: %v", err)
	}
}

func TestMockWebhookValidator_MissingSignature(t *testing.T) {
	// Arrange
	validator := NewMockWebhookValidator()
	payload := []byte(`{"charge_id": "ch_123"}`)
	signature := "" // firma vacía
	timestamp := time.Now().Format(time.RFC3339)

	// Act
	err := validator.ValidateSignature(payload, signature, timestamp)

	// Assert
	if err == nil {
		t.Error("expected error for missing signature, got nil")
	}
	if err.Error() != "webhook signature missing" {
		t.Errorf("expected 'webhook signature missing', got: %v", err)
	}
}

func TestMockWebhookValidator_TimestampTooOld(t *testing.T) {
	// Arrange
	validator := NewMockWebhookValidator()
	validator.MaxTimestampAge = 1 * time.Minute

	payload := []byte(`{"charge_id": "ch_123"}`)
	signature := "valid_signature"
	// Timestamp de hace 10 minutos (demasiado viejo)
	timestamp := time.Now().Add(-10 * time.Minute).Format(time.RFC3339)

	// Act
	err := validator.ValidateSignature(payload, signature, timestamp)

	// Assert
	if err == nil {
		t.Error("expected error for old timestamp, got nil")
	}
	if err.Error() != "webhook timestamp too old (replay attack?)" {
		t.Errorf("expected 'timestamp too old', got: %v", err)
	}
}

func TestMockWebhookValidator_TimestampInFuture(t *testing.T) {
	// Arrange
	validator := NewMockWebhookValidator()
	payload := []byte(`{"charge_id": "ch_123"}`)
	signature := "valid_signature"
	// Timestamp del futuro
	timestamp := time.Now().Add(2 * time.Minute).Format(time.RFC3339)

	// Act
	err := validator.ValidateSignature(payload, signature, timestamp)

	// Assert
	if err == nil {
		t.Error("expected error for future timestamp, got nil")
	}
	if err.Error() != "webhook timestamp in the future" {
		t.Errorf("expected 'timestamp in the future', got: %v", err)
	}
}

func TestMockWebhookValidator_InvalidTimestampFormat(t *testing.T) {
	// Arrange
	validator := NewMockWebhookValidator()
	payload := []byte(`{"charge_id": "ch_123"}`)
	signature := "valid_signature"
	timestamp := "invalid-timestamp-format"

	// Act
	err := validator.ValidateSignature(payload, signature, timestamp)

	// Assert
	if err == nil {
		t.Error("expected error for invalid timestamp format, got nil")
	}
	if err.Error() != "webhook timestamp invalid format" {
		t.Errorf("expected 'timestamp invalid format', got: %v", err)
	}
}
