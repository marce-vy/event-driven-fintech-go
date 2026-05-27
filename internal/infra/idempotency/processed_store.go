package idempotency

import (
	"context"
	"sync"
	"time"
)

// ProcessedStore manages idempotency for message processing in consumer contexts.
// It tracks processed messages by (consumerGroup, messageID) tuple and supports TTL-based expiry.
// Use this to prevent duplicate message handling in event-driven architectures (e.g., Kafka).
type ProcessedStore interface {
	// MarkIfNew marks a message as processed if it hasn't been seen before.
	// Returns true if the message is new and has been marked.
	// Returns false if the message was already processed (duplicate).
	// The message will automatically expire after ttl duration.
	MarkIfNew(ctx context.Context, consumerGroup, messageID string, ttl time.Duration) (bool, error)
}

// InMemoryProcessedStore is a thread-safe, in-memory implementation of ProcessedStore.
// Each message is tracked with its consumer group and expiry timestamp.
// Suitable for single-instance deployments, development, and testing.
// For distributed systems (multiple instances), use Redis or a persistent store.
type InMemoryProcessedStore struct {
	mu       sync.RWMutex
	messages map[string]time.Time // key: "consumerGroup:messageID", value: expiryTime
}

// NewInMemoryProcessedStore creates a new in-memory processed store.
func NewInMemoryProcessedStore() *InMemoryProcessedStore {
	return &InMemoryProcessedStore{
		messages: make(map[string]time.Time),
	}
}

// MarkIfNew marks a message as processed if it hasn't been seen before.
// Returns (true, nil) if the message is new.
// Returns (false, nil) if the message was already processed (duplicate).
// Expired messages are treated as new (automatic cleanup on access).
func (s *InMemoryProcessedStore) MarkIfNew(ctx context.Context, consumerGroup, messageID string, ttl time.Duration) (bool, error) {
	if messageID == "" {
		// Empty message IDs are always considered new (no idempotency enforcement)
		return true, nil
	}

	key := consumerGroup + ":" + messageID
	now := time.Now()
	expiryTime := now.Add(ttl)

	s.mu.Lock()
	defer s.mu.Unlock()

	// Check if message exists and hasn't expired
	if existingExpiry, exists := s.messages[key]; exists {
		if existingExpiry.After(now) {
			// Message is still valid (not expired), it's a duplicate
			return false, nil
		}
		// Message exists but is expired; treat as new and update expiry
	}

	// Mark as processed
	s.messages[key] = expiryTime
	return true, nil
}

// Reset clears all processed messages (useful for testing).
func (s *InMemoryProcessedStore) Reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.messages = make(map[string]time.Time)
}

// Count returns the current number of non-expired messages (for monitoring/testing).
func (s *InMemoryProcessedStore) Count() int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	now := time.Now()
	count := 0
	for _, expiry := range s.messages {
		if expiry.After(now) {
			count++
		}
	}
	return count
}
