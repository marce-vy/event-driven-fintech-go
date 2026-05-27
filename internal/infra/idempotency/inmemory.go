package idempotency

import (
	"context"
	"sync"

	ucgateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
)

// InMemoryChecker implementa idempotencia con un mapa en memoria.
// Apropiado para ambientes de desarrollo/testing o instancias únicas.
// Para producción con múltiples instancias, usar Redis o DB.
type InMemoryChecker struct {
	mu        sync.RWMutex
	processed map[string]bool
}

// NewInMemoryChecker crea un checker de idempotencia en memoria.
func NewInMemoryChecker() *InMemoryChecker {
	return &InMemoryChecker{
		processed: make(map[string]bool),
	}
}

// MarkProcessed registra un evento como procesado.
func (c *InMemoryChecker) MarkProcessed(ctx context.Context, eventID string) error {
	// Si no hay eventID, no podemos validar idempotencia (aceptamos el riesgo)
	if eventID == "" {
		return nil
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.processed[eventID] {
		return ucgateway.ErrAlreadyProcessed
	}

	c.processed[eventID] = true
	return nil
}

// Reset limpia el cache (útil para tests).
func (c *InMemoryChecker) Reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.processed = make(map[string]bool)
}
