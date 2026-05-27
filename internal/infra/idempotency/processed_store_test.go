package idempotency

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestInMemoryProcessedStore_MarkIfNew_FirstTime_ReturnsTrue(t *testing.T) {
	store := NewInMemoryProcessedStore()
	ctx := context.Background()

	isNew, err := store.MarkIfNew(ctx, "payments-cg", "msg_123", 1*time.Hour)

	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	if !isNew {
		t.Errorf("expected first call to return true, got false")
	}
}

func TestInMemoryProcessedStore_MarkIfNew_Duplicate_ReturnsFalse(t *testing.T) {
	store := NewInMemoryProcessedStore()
	ctx := context.Background()

	// First call
	_, _ = store.MarkIfNew(ctx, "payments-cg", "msg_123", 1*time.Hour)

	// Second call with same group and ID
	isNew, err := store.MarkIfNew(ctx, "payments-cg", "msg_123", 1*time.Hour)

	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	if isNew {
		t.Errorf("expected duplicate to return false, got true")
	}
}

func TestInMemoryProcessedStore_MarkIfNew_DifferentGroup_SameID_ReturnsTrue(t *testing.T) {
	store := NewInMemoryProcessedStore()
	ctx := context.Background()

	// First call: payments-cg
	_, _ = store.MarkIfNew(ctx, "payments-cg", "msg_123", 1*time.Hour)

	// Second call: different group, same ID
	isNew, err := store.MarkIfNew(ctx, "wallet-cg", "msg_123", 1*time.Hour)

	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	if !isNew {
		t.Errorf("expected different consumer group to return true, got false")
	}
}

func TestInMemoryProcessedStore_MarkIfNew_SameGroup_DifferentID_ReturnsTrue(t *testing.T) {
	store := NewInMemoryProcessedStore()
	ctx := context.Background()

	// First call: msg_123
	_, _ = store.MarkIfNew(ctx, "payments-cg", "msg_123", 1*time.Hour)

	// Second call: same group, different ID
	isNew, err := store.MarkIfNew(ctx, "payments-cg", "msg_456", 1*time.Hour)

	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	if !isNew {
		t.Errorf("expected different message ID to return true, got false")
	}
}

func TestInMemoryProcessedStore_MarkIfNew_EmptyMessageID_AlwaysReturnsTrue(t *testing.T) {
	store := NewInMemoryProcessedStore()
	ctx := context.Background()

	// Empty message IDs should always be treated as new
	isNew1, _ := store.MarkIfNew(ctx, "payments-cg", "", 1*time.Hour)
	isNew2, _ := store.MarkIfNew(ctx, "payments-cg", "", 1*time.Hour)

	if !isNew1 {
		t.Errorf("first empty message ID should return true, got false")
	}
	if !isNew2 {
		t.Errorf("second empty message ID should return true, got false")
	}
}

func TestInMemoryProcessedStore_MarkIfNew_TTLExpiry_AllowsReprocessing(t *testing.T) {
	store := NewInMemoryProcessedStore()
	ctx := context.Background()

	// Mark with very short TTL
	isNew1, _ := store.MarkIfNew(ctx, "payments-cg", "msg_123", 100*time.Millisecond)
	if !isNew1 {
		t.Errorf("first call should return true, got false")
	}

	// Verify duplicate is rejected
	isNew2, _ := store.MarkIfNew(ctx, "payments-cg", "msg_123", 100*time.Millisecond)
	if isNew2 {
		t.Errorf("second call (before expiry) should return false, got true")
	}

	// Wait for TTL to expire
	time.Sleep(150 * time.Millisecond)

	// After expiry, should allow reprocessing
	isNew3, _ := store.MarkIfNew(ctx, "payments-cg", "msg_123", 100*time.Millisecond)
	if !isNew3 {
		t.Errorf("call after TTL expiry should return true, got false")
	}
}

func TestInMemoryProcessedStore_MarkIfNew_Concurrent_ThreadSafe(t *testing.T) {
	store := NewInMemoryProcessedStore()
	ctx := context.Background()

	const numGoroutines = 10
	const numIterations = 100

	var successCount int32

	var wg sync.WaitGroup
	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < numIterations; j++ {
				isNew, _ := store.MarkIfNew(ctx, "payments-cg", "msg_concurrent", 1*time.Hour)
				if isNew {
					atomic.AddInt32(&successCount, 1)
				}
			}
		}()
	}

	wg.Wait()

	// Only one goroutine should successfully mark the message as new
	if successCount != 1 {
		t.Errorf("expected exactly 1 success, got %d", successCount)
	}
}

func TestInMemoryProcessedStore_Concurrent_MultipleMessages(t *testing.T) {
	store := NewInMemoryProcessedStore()
	ctx := context.Background()

	const numGoroutines = 10
	const numMessages = 10

	var wg sync.WaitGroup
	successCounts := make([]int32, numMessages)

	// Each message should be marked exactly once across all goroutines
	for msgIdx := 0; msgIdx < numMessages; msgIdx++ {
		for i := 0; i < numGoroutines; i++ {
			wg.Add(1)
			go func(msgID int) {
				defer wg.Done()
				messageID := "msg_" + string(rune(msgID))
				isNew, _ := store.MarkIfNew(ctx, "payments-cg", messageID, 1*time.Hour)
				if isNew {
					atomic.AddInt32(&successCounts[msgID], 1)
				}
			}(msgIdx)
		}
	}

	wg.Wait()

	// Each message should be marked exactly once
	for i, count := range successCounts {
		if count != 1 {
			t.Errorf("message %d: expected 1 success, got %d", i, count)
		}
	}
}

func TestInMemoryProcessedStore_Reset_ClearsAllMessages(t *testing.T) {
	store := NewInMemoryProcessedStore()
	ctx := context.Background()

	// Add some messages
	store.MarkIfNew(ctx, "payments-cg", "msg_1", 1*time.Hour)
	store.MarkIfNew(ctx, "wallet-cg", "msg_2", 1*time.Hour)
	store.MarkIfNew(ctx, "gateway-cg", "msg_3", 1*time.Hour)

	if store.Count() != 3 {
		t.Errorf("expected 3 messages, got %d", store.Count())
	}

	// Reset
	store.Reset()

	if store.Count() != 0 {
		t.Errorf("expected 0 messages after reset, got %d", store.Count())
	}

	// Messages should be processable again
	isNew, _ := store.MarkIfNew(ctx, "payments-cg", "msg_1", 1*time.Hour)
	if !isNew {
		t.Errorf("message should be new after reset, got false")
	}
}

func TestInMemoryProcessedStore_Count_ExcludesExpiredMessages(t *testing.T) {
	store := NewInMemoryProcessedStore()
	ctx := context.Background()

	// Add message with short TTL
	store.MarkIfNew(ctx, "payments-cg", "msg_short", 50*time.Millisecond)

	// Add message with long TTL
	store.MarkIfNew(ctx, "payments-cg", "msg_long", 1*time.Hour)

	if store.Count() != 2 {
		t.Errorf("expected 2 messages, got %d", store.Count())
	}

	// Wait for short TTL to expire
	time.Sleep(100 * time.Millisecond)

	// Count should only include non-expired messages
	if store.Count() != 1 {
		t.Errorf("expected 1 message (short TTL expired), got %d", store.Count())
	}
}

func TestInMemoryProcessedStore_MultipleConsumerGroups(t *testing.T) {
	// Table-driven test for multiple consumer groups
	tests := []struct {
		name           string
		group1, group2 string
		sameID         string
		expectBothNew  bool
	}{
		{
			name:          "payments and wallet groups same message ID",
			group1:        "payments-cg",
			group2:        "wallet-cg",
			sameID:        "msg_123",
			expectBothNew: true,
		},
		{
			name:          "gateway and wallet groups same message ID",
			group1:        "gateway-cg",
			group2:        "wallet-cg",
			sameID:        "msg_456",
			expectBothNew: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := NewInMemoryProcessedStore()
			ctx := context.Background()

			isNew1, _ := store.MarkIfNew(ctx, tt.group1, tt.sameID, 1*time.Hour)
			isNew2, _ := store.MarkIfNew(ctx, tt.group2, tt.sameID, 1*time.Hour)

			if isNew1 != tt.expectBothNew || isNew2 != tt.expectBothNew {
				t.Errorf("expected both new=%v, got new1=%v, new2=%v", tt.expectBothNew, isNew1, isNew2)
			}
		})
	}
}
