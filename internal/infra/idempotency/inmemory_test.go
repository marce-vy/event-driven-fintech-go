package idempotency

import (
	"context"
	"testing"

	ucgateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
)

func TestInMemoryChecker_MarkProcessed_FirstTime_ShouldSucceed(t *testing.T) {
	// Arrange
	checker := NewInMemoryChecker()
	ctx := context.Background()
	eventID := "evt_123"

	// Act
	err := checker.MarkProcessed(ctx, eventID)

	// Assert
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
}

func TestInMemoryChecker_MarkProcessed_Duplicate_ShouldReturnAlreadyProcessed(t *testing.T) {
	// Arrange
	checker := NewInMemoryChecker()
	ctx := context.Background()
	eventID := "evt_123"

	// Act
	_ = checker.MarkProcessed(ctx, eventID)
	err := checker.MarkProcessed(ctx, eventID)

	// Assert
	if err != ucgateway.ErrAlreadyProcessed {
		t.Errorf("expected ErrAlreadyProcessed, got %v", err)
	}
}

func TestInMemoryChecker_MarkProcessed_EmptyEventID_ShouldAccept(t *testing.T) {
	// Arrange
	checker := NewInMemoryChecker()
	ctx := context.Background()

	// Act
	err := checker.MarkProcessed(ctx, "")

	// Assert
	if err != nil {
		t.Errorf("expected no error for empty eventID, got %v", err)
	}
}

func TestInMemoryChecker_Reset_ShouldClearCache(t *testing.T) {
	// Arrange
	checker := NewInMemoryChecker()
	ctx := context.Background()
	eventID := "evt_123"

	// Act
	_ = checker.MarkProcessed(ctx, eventID)
	checker.Reset()
	err := checker.MarkProcessed(ctx, eventID)

	// Assert
	if err != nil {
		t.Errorf("expected no error after reset, got %v", err)
	}
}
