package gateway

import "context"

// mockIdempotencyChecker es un mock para tests que permite controlar el comportamiento.
type mockIdempotencyChecker struct {
	processed map[string]bool
	err       error
}

func newMockIdempotencyChecker() *mockIdempotencyChecker {
	return &mockIdempotencyChecker{
		processed: make(map[string]bool),
	}
}

func (m *mockIdempotencyChecker) MarkProcessed(ctx context.Context, eventID string) error {
	if m.err != nil {
		return m.err
	}

	if eventID == "" {
		return nil
	}

	if m.processed[eventID] {
		return ErrAlreadyProcessed
	}

	m.processed[eventID] = true
	return nil
}

func (m *mockIdempotencyChecker) Reset() {
	m.processed = make(map[string]bool)
}
