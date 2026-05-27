package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/infra/idempotency"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
	wallet "github.com/marce-vy/event-driven-fintech-go/internal/wallet/usecase"
)

// mockProcessedStore implements ProcessedStore for testing
type mockProcessedStore struct {
	mu      sync.Mutex
	marked  map[string]bool
	err     error
	callLog []struct {
		group     string
		messageID string
		ttl       time.Duration
		result    bool
	}
}

func newMockProcessedStore() *mockProcessedStore {
	return &mockProcessedStore{
		marked: make(map[string]bool),
	}
}

func (m *mockProcessedStore) MarkIfNew(ctx context.Context, consumerGroup, messageID string, ttl time.Duration) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.err != nil {
		return false, m.err
	}

	key := consumerGroup + ":" + messageID
	isNew := !m.marked[key]
	if isNew {
		m.marked[key] = true
	}

	m.callLog = append(m.callLog, struct {
		group     string
		messageID string
		ttl       time.Duration
		result    bool
	}{group: consumerGroup, messageID: messageID, ttl: ttl, result: isNew})

	return isNew, nil
}

// mockWalletCommandService implements WalletCommandService for testing
type mockWalletCommandService struct {
	mu    sync.Mutex
	calls []wallet.WalletDebitRequest
	err   error
}

func (m *mockWalletCommandService) HandleWalletDebitRequested(ctx context.Context, req wallet.WalletDebitRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, req)
	return m.err
}

func ctxWithMessageID(messageID string) context.Context {
	return message.WithHeaders(context.Background(), map[string]string{"message_id": messageID})
}

// Tests

func TestWalletCommandHandler_NewMessage_ProcessesAndMarks(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockWalletCommandService{}
	handler := newWalletCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_wallet_123")

	msg := WalletDebitRequestedV1{
		Type:           TypeWalletDebitRequested,
		Version:        "v1",
		PaymentID:      "pay_456",
		WalletID:       "wallet_789",
		Amount:         5000,
		Currency:       "USD",
		IdempotencyKey: "idem_key",
	}
	payload, _ := json.Marshal(msg)

	err := handler(ctx, payload)

	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	if len(svc.calls) != 1 {
		t.Errorf("expected 1 HandleWalletDebitRequested call, got %d", len(svc.calls))
	}
	if svc.calls[0].PaymentID != "pay_456" {
		t.Errorf("expected payment_id pay_456, got %v", svc.calls[0].PaymentID)
	}
}

func TestWalletCommandHandler_DuplicateMessage_SkipsProcessing(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockWalletCommandService{}
	handler := newWalletCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_wallet_123")

	msg := WalletDebitRequestedV1{
		Type:           TypeWalletDebitRequested,
		Version:        "v1",
		PaymentID:      "pay_456",
		WalletID:       "wallet_789",
		Amount:         5000,
		Currency:       "USD",
		IdempotencyKey: "idem_key",
	}
	payload, _ := json.Marshal(msg)

	// First call should process
	handler(ctx, payload)
	if len(svc.calls) != 1 {
		t.Fatalf("first call should process, got %d calls", len(svc.calls))
	}

	// Second call should be deduplicated
	handler(ctx, payload)
	if len(svc.calls) != 1 {
		t.Errorf("duplicate should not process, expected 1 call, got %d", len(svc.calls))
	}
}

func TestWalletCommandHandler_NoStore_ProcessesNormally(t *testing.T) {
	svc := &mockWalletCommandService{}
	handler := newWalletCommandHandler(svc, nil)
	ctx := context.Background()

	msg := WalletDebitRequestedV1{
		Type:           TypeWalletDebitRequested,
		Version:        "v1",
		MessageID:      "msg_wallet_123",
		PaymentID:      "pay_456",
		WalletID:       "wallet_789",
		Amount:         5000,
		Currency:       "USD",
		IdempotencyKey: "idem_key",
	}
	payload, _ := json.Marshal(msg)

	// Without store, duplicates should be processed
	handler(ctx, payload)
	handler(ctx, payload)

	if len(svc.calls) != 2 {
		t.Errorf("without store, all messages should process, expected 2 calls, got %d", len(svc.calls))
	}
}

func TestWalletCommandHandler_PropagatesError(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockWalletCommandService{err: errors.New("wallet svc down")}
	handler := newWalletCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_wallet_err")

	msg := WalletDebitRequestedV1{
		Type:           TypeWalletDebitRequested,
		PaymentID:      "pay_err",
		WalletID:       "wallet_err",
		Amount:         100,
		Currency:       "USD",
		IdempotencyKey: "idem_err",
	}
	payload, _ := json.Marshal(msg)

	err := handler(ctx, payload)
	if err == nil {
		t.Fatalf("expected error to propagate, got nil")
	}
}

func TestWalletCommandHandler_RealProcessedStore_Integration(t *testing.T) {
	store := idempotency.NewInMemoryProcessedStore()
	svc := &mockWalletCommandService{}
	handler := newWalletCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_wallet_integration")

	msg := WalletDebitRequestedV1{
		Type:           TypeWalletDebitRequested,
		Version:        "v1",
		PaymentID:      "pay_123",
		WalletID:       "wallet_456",
		Amount:         1000,
		Currency:       "USD",
		IdempotencyKey: "idem_key_1",
	}
	payload, _ := json.Marshal(msg)

	// First call processes
	handler(ctx, payload)
	if len(svc.calls) != 1 {
		t.Errorf("first call should process, got %d calls", len(svc.calls))
	}

	// Second call is deduplicated
	handler(ctx, payload)
	if len(svc.calls) != 1 {
		t.Errorf("duplicate should not process, expected 1 call, got %d", len(svc.calls))
	}
}

func TestWalletCommandHandler_ConsumerGroupCorrect(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockWalletCommandService{}
	handler := newWalletCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_wallet_check_group")

	msg := WalletDebitRequestedV1{
		Type:           TypeWalletDebitRequested,
		PaymentID:      "pay_123",
		WalletID:       "wallet_456",
		Amount:         1000,
		Currency:       "USD",
		IdempotencyKey: "idem_key_2",
	}
	payload, _ := json.Marshal(msg)

	handler(ctx, payload)

	if len(store.callLog) != 1 {
		t.Fatalf("expected 1 MarkIfNew call, got %d", len(store.callLog))
	}

	if store.callLog[0].group != ConsumerGroupWallet {
		t.Errorf("expected consumer group %s, got %s", ConsumerGroupWallet, store.callLog[0].group)
	}

	if store.callLog[0].messageID != "msg_wallet_check_group" {
		t.Errorf("expected message ID msg_wallet_check_group, got %s", store.callLog[0].messageID)
	}

	if store.callLog[0].ttl != MessageTTL {
		t.Errorf("expected TTL %v, got %v", MessageTTL, store.callLog[0].ttl)
	}
}

func TestWalletCommandHandler_UsesHeaderMessageID(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockWalletCommandService{}
	handler := newWalletCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_header_only")

	msg := WalletDebitRequestedV1{
		Type:      TypeWalletDebitRequested,
		PaymentID: "pay_123",
	}
	payload, _ := json.Marshal(msg)

	_ = handler(ctx, payload)

	if len(store.callLog) != 1 {
		t.Fatalf("expected 1 MarkIfNew call, got %d", len(store.callLog))
	}
	if store.callLog[0].messageID != "msg_header_only" {
		t.Fatalf("expected message ID msg_header_only, got %s", store.callLog[0].messageID)
	}
}

func TestWalletCommandHandler_InvalidPayload_IsPoison(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockWalletCommandService{}
	handler := newWalletCommandHandler(svc, store)

	err := handler(context.Background(), []byte(`{`))
	if !errtax.IsPoison(err) {
		t.Fatalf("expected poison error, got %v", err)
	}
}

func TestWalletCommandHandler_IdempotencyFailure_IsRetryable(t *testing.T) {
	store := &mockProcessedStore{
		marked: make(map[string]bool),
		err:    errors.New("store unavailable"),
	}
	svc := &mockWalletCommandService{}
	handler := newWalletCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_123")

	msg := WalletDebitRequestedV1{
		Type:           TypeWalletDebitRequested,
		PaymentID:      "pay_123",
		WalletID:       "wallet_123",
		Amount:         1000,
		Currency:       "USD",
		IdempotencyKey: "idem",
	}
	payload, _ := json.Marshal(msg)

	err := handler(ctx, payload)
	if !errtax.IsRetryable(err) {
		t.Fatalf("expected retryable error, got %v", err)
	}
}
