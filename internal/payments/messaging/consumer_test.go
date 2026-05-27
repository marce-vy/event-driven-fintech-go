package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	"github.com/marce-vy/event-driven-fintech-go/internal/infra/idempotency"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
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

// mockPaymentService implements PaymentService for testing
type mockPaymentService struct {
	mu                       sync.Mutex
	paymentRequestedCalls    []domain.PaymentID
	walletDebitedCalls       []domain.PaymentID
	walletDebitRejectedCalls []domain.PaymentID
	paymentErr               error
	walletDebitedErr         error
	walletRejectedErr        error
}

func (m *mockPaymentService) HandlePaymentRequested(ctx context.Context, paymentID domain.PaymentID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.paymentRequestedCalls = append(m.paymentRequestedCalls, paymentID)
	return m.paymentErr
}

func (m *mockPaymentService) HandleWalletDebited(ctx context.Context, paymentID domain.PaymentID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.walletDebitedCalls = append(m.walletDebitedCalls, paymentID)
	return m.walletDebitedErr
}

func (m *mockPaymentService) HandleWalletDebitRejected(ctx context.Context, paymentID domain.PaymentID, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.walletDebitRejectedCalls = append(m.walletDebitRejectedCalls, paymentID)
	return m.walletRejectedErr
}

func ctxWithMessageID(messageID string) context.Context {
	return message.WithHeaders(context.Background(), map[string]string{"message_id": messageID})
}

// Tests

func TestPaymentRequestedHandler_NewMessage_ProcessesAndMarks(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockPaymentService{}
	handler := newPaymentRequestedHandler(svc, store)
	ctx := ctxWithMessageID("msg_123")

	msg := PaymentRequestedV1{
		Type:      TypePaymentRequested,
		Version:   "v1",
		PaymentID: "pay_456",
		WalletID:  "wallet_789",
		Amount:    1000,
		Currency:  "USD",
	}
	payload, _ := json.Marshal(msg)

	err := handler(ctx, payload)

	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	if len(svc.paymentRequestedCalls) != 1 {
		t.Errorf("expected 1 HandlePaymentRequested call, got %d", len(svc.paymentRequestedCalls))
	}
	if svc.paymentRequestedCalls[0] != "pay_456" {
		t.Errorf("expected payment_id pay_456, got %v", svc.paymentRequestedCalls[0])
	}
}

func TestPaymentRequestedHandler_DuplicateMessage_SkipsProcessing(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockPaymentService{}
	handler := newPaymentRequestedHandler(svc, store)
	ctx := ctxWithMessageID("msg_123")

	msg := PaymentRequestedV1{
		Type:      TypePaymentRequested,
		Version:   "v1",
		PaymentID: "pay_456",
		WalletID:  "wallet_789",
		Amount:    1000,
		Currency:  "USD",
	}
	payload, _ := json.Marshal(msg)

	// First call should process
	handler(ctx, payload)
	if len(svc.paymentRequestedCalls) != 1 {
		t.Fatalf("first call should process, got %d calls", len(svc.paymentRequestedCalls))
	}

	// Second call should be deduplicated
	handler(ctx, payload)
	if len(svc.paymentRequestedCalls) != 1 {
		t.Errorf("duplicate should not process, expected 1 call, got %d", len(svc.paymentRequestedCalls))
	}
}

func TestPaymentRequestedHandler_NoStore_ProcessesNormally(t *testing.T) {
	svc := &mockPaymentService{}
	handler := newPaymentRequestedHandler(svc, nil)
	ctx := context.Background()

	msg := PaymentRequestedV1{
		Type:      TypePaymentRequested,
		Version:   "v1",
		MessageID: "msg_123",
		PaymentID: "pay_456",
		WalletID:  "wallet_789",
		Amount:    1000,
		Currency:  "USD",
	}
	payload, _ := json.Marshal(msg)

	// Without store, duplicates should be processed
	handler(ctx, payload)
	handler(ctx, payload)

	if len(svc.paymentRequestedCalls) != 2 {
		t.Errorf("without store, all messages should process, expected 2 calls, got %d", len(svc.paymentRequestedCalls))
	}
}

func TestPaymentRequestedHandler_PropagatesError(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockPaymentService{paymentErr: errors.New("payments svc down")}
	handler := newPaymentRequestedHandler(svc, store)
	ctx := ctxWithMessageID("msg_pay_err")

	msg := PaymentRequestedV1{
		Type:      TypePaymentRequested,
		PaymentID: "pay_err",
		WalletID:  "wallet_err",
		Amount:    1000,
		Currency:  "USD",
	}
	payload, _ := json.Marshal(msg)

	err := handler(ctx, payload)
	if err == nil {
		t.Fatalf("expected error to propagate, got nil")
	}
}

func TestPaymentRequestedHandler_RealProcessedStore_Integration(t *testing.T) {
	store := idempotency.NewInMemoryProcessedStore()
	svc := &mockPaymentService{}
	handler := newPaymentRequestedHandler(svc, store)
	ctx := ctxWithMessageID("msg_integration")

	msg := PaymentRequestedV1{
		Type:      TypePaymentRequested,
		Version:   "v1",
		PaymentID: "pay_123",
		WalletID:  "wallet_456",
		Amount:    5000,
		Currency:  "USD",
	}
	payload, _ := json.Marshal(msg)

	// First call processes
	handler(ctx, payload)
	if len(svc.paymentRequestedCalls) != 1 {
		t.Errorf("first call should process, got %d calls", len(svc.paymentRequestedCalls))
	}

	// Second call is deduplicated
	handler(ctx, payload)
	if len(svc.paymentRequestedCalls) != 1 {
		t.Errorf("duplicate should not process, expected 1 call, got %d", len(svc.paymentRequestedCalls))
	}
}

func TestWalletEventsHandler_WalletDebitedDuplicate_OnlyProcessesOnce(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockPaymentService{}
	handler := newWalletEventsHandler(svc, store)
	ctx := ctxWithMessageID("msg_wallet_123")

	msg := WalletEventMessage{
		Type:      "WalletDebited",
		PaymentID: "pay_456",
	}
	payload, _ := json.Marshal(msg)

	// First call processes
	handler(ctx, payload)
	if len(svc.walletDebitedCalls) != 1 {
		t.Fatalf("first call should process, got %d calls", len(svc.walletDebitedCalls))
	}

	// Second call is deduplicated
	handler(ctx, payload)
	if len(svc.walletDebitedCalls) != 1 {
		t.Errorf("duplicate should not process, expected 1 call, got %d", len(svc.walletDebitedCalls))
	}
}

func TestWalletEventsHandler_PropagatesError(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockPaymentService{walletDebitedErr: errors.New("db down")}
	handler := newWalletEventsHandler(svc, store)
	ctx := ctxWithMessageID("msg_wallet_err")

	msg := WalletEventMessage{
		Type:      "WalletDebited",
		PaymentID: "pay_err",
	}
	payload, _ := json.Marshal(msg)

	err := handler(ctx, payload)
	if err == nil {
		t.Fatalf("expected error to propagate, got nil")
	}
}

func TestWalletEventsHandler_PropagatesErrorOnRejected(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockPaymentService{walletRejectedErr: errors.New("psp fail")}
	handler := newWalletEventsHandler(svc, store)
	ctx := ctxWithMessageID("msg_wallet_rej_err")

	msg := WalletEventMessage{
		Type:      "WalletDebitRejected",
		PaymentID: "pay_err",
		Reason:    "declined",
	}
	payload, _ := json.Marshal(msg)

	err := handler(ctx, payload)
	if err == nil {
		t.Fatalf("expected error to propagate, got nil")
	}
}

func TestConsumerGroups_SameMessageID_DifferentGroups_BothProcess(t *testing.T) {
	store := idempotency.NewInMemoryProcessedStore()

	// Payments BC
	paymentSvc := &mockPaymentService{}
	paymentHandler := newPaymentRequestedHandler(paymentSvc, store)

	// Wallet Events (different consumer group)
	walletSvc := &mockPaymentService{}
	walletHandler := newWalletEventsHandler(walletSvc, store)

	// Same message ID but different events
	messageID := "msg_shared"

	ctx := ctxWithMessageID(messageID)

	paymentMsg := PaymentRequestedV1{
		Type:      TypePaymentRequested,
		PaymentID: "pay_123",
		WalletID:  "wallet_456",
		Amount:    1000,
		Currency:  "USD",
	}
	paymentPayload, _ := json.Marshal(paymentMsg)

	walletMsg := WalletEventMessage{
		Type:      "WalletDebited",
		PaymentID: "pay_123",
	}
	walletPayload, _ := json.Marshal(walletMsg)

	// Process both
	paymentHandler(ctx, paymentPayload)
	walletHandler(ctx, walletPayload)

	// Both should succeed (different consumer groups)
	if len(paymentSvc.paymentRequestedCalls) != 1 {
		t.Errorf("payment handler should process, got %d calls", len(paymentSvc.paymentRequestedCalls))
	}
	if len(walletSvc.walletDebitedCalls) != 1 {
		t.Errorf("wallet handler should process, got %d calls", len(walletSvc.walletDebitedCalls))
	}
}

func TestPaymentRequestedHandler_ConsumerGroupCorrect(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockPaymentService{}
	handler := newPaymentRequestedHandler(svc, store)
	ctx := ctxWithMessageID("msg_check_group")

	msg := PaymentRequestedV1{
		Type:      TypePaymentRequested,
		PaymentID: "pay_123",
		WalletID:  "wallet_456",
		Amount:    1000,
		Currency:  "USD",
	}
	payload, _ := json.Marshal(msg)

	handler(ctx, payload)

	if len(store.callLog) != 1 {
		t.Fatalf("expected 1 MarkIfNew call, got %d", len(store.callLog))
	}

	if store.callLog[0].group != ConsumerGroupPayments {
		t.Errorf("expected consumer group %s, got %s", ConsumerGroupPayments, store.callLog[0].group)
	}

	if store.callLog[0].messageID != "msg_check_group" {
		t.Errorf("expected message ID msg_check_group, got %s", store.callLog[0].messageID)
	}

	if store.callLog[0].ttl != MessageTTL {
		t.Errorf("expected TTL %v, got %v", MessageTTL, store.callLog[0].ttl)
	}
}

func TestPaymentRequestedHandler_UsesHeaderMessageID(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockPaymentService{}
	handler := newPaymentRequestedHandler(svc, store)
	ctx := ctxWithMessageID("msg_header_only")

	msg := PaymentRequestedV1{
		Type:      TypePaymentRequested,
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

func TestPaymentRequestedHandler_InvalidPayload_IsPoison(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockPaymentService{}
	handler := newPaymentRequestedHandler(svc, store)

	err := handler(context.Background(), []byte(`{`))
	if !errtax.IsPoison(err) {
		t.Fatalf("expected poison error, got %v", err)
	}
}

func TestPaymentRequestedHandler_IdempotencyFailure_IsRetryable(t *testing.T) {
	store := &mockProcessedStore{
		marked: make(map[string]bool),
		err:    errors.New("store unavailable"),
	}
	svc := &mockPaymentService{}
	handler := newPaymentRequestedHandler(svc, store)
	ctx := ctxWithMessageID("msg_123")

	msg := PaymentRequestedV1{
		Type:      TypePaymentRequested,
		PaymentID: "pay_123",
		WalletID:  "wallet_123",
		Amount:    1000,
		Currency:  "USD",
	}
	payload, _ := json.Marshal(msg)

	err := handler(ctx, payload)
	if !errtax.IsRetryable(err) {
		t.Fatalf("expected retryable error, got %v", err)
	}
}
