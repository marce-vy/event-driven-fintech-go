package gateway

import (
	"errors"
	"time"
)

// MockWebhookValidator simula validación de firma para tests/desarrollo.
// En producción se reemplaza por implementación real con HMAC-SHA256.
type MockWebhookValidator struct {
	// ValidSignature define si la firma se considera válida.
	ValidSignature bool
	// MaxTimestampAge es el tiempo máximo permitido desde el evento.
	MaxTimestampAge time.Duration
}

func NewMockWebhookValidator() *MockWebhookValidator {
	return &MockWebhookValidator{
		ValidSignature:  true, // por defecto acepta todo
		MaxTimestampAge: 5 * time.Minute,
	}
}

// ValidateSignature simula validación de firma.
// Implementación simplificada sin criptografía real.
func (v *MockWebhookValidator) ValidateSignature(payload []byte, signature string, timestamp string) error {
	// Validar que la firma no esté vacía
	if signature == "" {
		return errors.New("webhook signature missing")
	}

	// Simular validación de firma
	if !v.ValidSignature {
		return errors.New("webhook signature invalid")
	}

	// Validar timestamp para prevenir replay attacks
	if timestamp != "" {
		eventTime, err := time.Parse(time.RFC3339, timestamp)
		if err != nil {
			return errors.New("webhook timestamp invalid format")
		}

		age := time.Since(eventTime)
		if age > v.MaxTimestampAge {
			return errors.New("webhook timestamp too old (replay attack?)")
		}
		if age < -1*time.Minute {
			return errors.New("webhook timestamp in the future")
		}
	}

	return nil
}
