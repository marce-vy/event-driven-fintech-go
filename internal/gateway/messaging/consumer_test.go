package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	ucgateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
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

// mockGatewayCommandService implements GatewayCommandService for testing
type mockGatewayCommandService struct {
	mu    sync.Mutex
	calls []ucgateway.ChargeRequested
	err   error
}

func (m *mockGatewayCommandService) HandleChargeRequested(ctx context.Context, req ucgateway.ChargeRequested) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, req)
	return m.err
}

// mockPaymentGatewayEventHandler implements PaymentGatewayEventHandler for testing
type mockPaymentGatewayEventHandler struct {
	mu             sync.Mutex
	succeededCalls []domain.PaymentID
	failedCalls    []domain.PaymentID
	succeedErr     error
	failErr        error
}

func (m *mockPaymentGatewayEventHandler) HandleGatewayChargeSucceeded(ctx context.Context, paymentID domain.PaymentID, chargeID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.succeededCalls = append(m.succeededCalls, paymentID)
	return m.succeedErr
}

func (m *mockPaymentGatewayEventHandler) HandleGatewayChargeFailed(ctx context.Context, paymentID domain.PaymentID, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failedCalls = append(m.failedCalls, paymentID)
	return m.failErr
}

func ctxWithMessageID(messageID string) context.Context {
	return message.WithHeaders(context.Background(), map[string]string{"message_id": messageID})
}

// Tests for command handler

func TestGatewayCommandHandler_NewMessage_ProcessesAndMarks(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockGatewayCommandService{}
	handler := newGatewayCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_gateway_123")

	msg := GatewayChargeRequestedV1{
		Type:      TypeGatewayChargeRequested,
		Version:   "v1",
		PaymentID: "pay_456",
		Amount:    5000,
		Currency:  "USD",
	}
	payload, _ := json.Marshal(msg)

	err := handler(ctx, payload)

	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}
	if len(svc.calls) != 1 {
		t.Errorf("expected 1 HandleChargeRequested call, got %d", len(svc.calls))
	}
	if svc.calls[0].PaymentID != "pay_456" {
		t.Errorf("expected payment_id pay_456, got %v", svc.calls[0].PaymentID)
	}
}

func TestGatewayCommandHandler_DuplicateMessage_SkipsProcessing(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockGatewayCommandService{}
	handler := newGatewayCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_gateway_123")

	msg := GatewayChargeRequestedV1{
		Type:      TypeGatewayChargeRequested,
		Version:   "v1",
		PaymentID: "pay_456",
		Amount:    5000,
		Currency:  "USD",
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

func TestGatewayCommandHandler_PropagatesError(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockGatewayCommandService{err: errors.New("psp down")}
	handler := newGatewayCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_gateway_err")

	msg := GatewayChargeRequestedV1{
		Type:      TypeGatewayChargeRequested,
		PaymentID: "pay_err",
		Amount:    100,
		Currency:  "USD",
	}
	payload, _ := json.Marshal(msg)

	err := handler(ctx, payload)
	if err == nil {
		t.Fatalf("expected error to propagate, got nil")
	}
}

func TestGatewayCommandHandler_RealProcessedStore_Integration(t *testing.T) {
	store := idempotency.NewInMemoryProcessedStore()
	svc := &mockGatewayCommandService{}
	handler := newGatewayCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_gateway_integration")

	msg := GatewayChargeRequestedV1{
		Type:      TypeGatewayChargeRequested,
		Version:   "v1",
		PaymentID: "pay_123",
		Amount:    1000,
		Currency:  "USD",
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

func TestGatewayEventsHandler_ChargeSucceeded_Duplicate_OnlyProcessesOnce(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockPaymentGatewayEventHandler{}
	handler := newGatewayEventsHandler(svc, store)
	ctx := ctxWithMessageID("msg_gateway_succeeded")

	msg := GatewayEventV1{
		Type:      TypeGatewayChargeSucceeded,
		Version:   "v1",
		PaymentID: "pay_456",
		ChargeID:  "charge_789",
	}
	payload, _ := json.Marshal(msg)

	// First call processes
	handler(ctx, payload)
	if len(svc.succeededCalls) != 1 {
		t.Fatalf("first call should process, got %d calls", len(svc.succeededCalls))
	}

	// Second call is deduplicated
	handler(ctx, payload)
	if len(svc.succeededCalls) != 1 {
		t.Errorf("duplicate should not process, expected 1 call, got %d", len(svc.succeededCalls))
	}
}

func TestGatewayEventsHandler_ChargeFailed_Duplicate_OnlyProcessesOnce(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockPaymentGatewayEventHandler{}
	handler := newGatewayEventsHandler(svc, store)
	ctx := ctxWithMessageID("msg_gateway_failed")

	msg := GatewayEventV1{
		Type:      TypeGatewayChargeFailed,
		Version:   "v1",
		PaymentID: "pay_456",
		Reason:    "declined",
	}
	payload, _ := json.Marshal(msg)

	// First call processes
	handler(ctx, payload)
	if len(svc.failedCalls) != 1 {
		t.Fatalf("first call should process, got %d calls", len(svc.failedCalls))
	}

	// Second call is deduplicated
	handler(ctx, payload)
	if len(svc.failedCalls) != 1 {
		t.Errorf("duplicate should not process, expected 1 call, got %d", len(svc.failedCalls))
	}
}

func TestGatewayCommandAndEvents_DifferentGroups_SameID_BothProcess(t *testing.T) {
	store := idempotency.NewInMemoryProcessedStore()

	// Command handler
	cmdSvc := &mockGatewayCommandService{}
	cmdHandler := newGatewayCommandHandler(cmdSvc, store)

	// Event handler
	eventSvc := &mockPaymentGatewayEventHandler{}
	eventHandler := newGatewayEventsHandler(eventSvc, store)

	messageID := "msg_shared"
	ctx := ctxWithMessageID(messageID)

	// Command
	cmdMsg := GatewayChargeRequestedV1{
		Type:      TypeGatewayChargeRequested,
		PaymentID: "pay_123",
		Amount:    1000,
		Currency:  "USD",
	}
	cmdPayload, _ := json.Marshal(cmdMsg)

	// Event
	eventMsg := GatewayEventV1{
		Type:      TypeGatewayChargeSucceeded,
		PaymentID: "pay_123",
		ChargeID:  "charge_123",
	}
	eventPayload, _ := json.Marshal(eventMsg)

	// Process both
	cmdHandler(ctx, cmdPayload)
	eventHandler(ctx, eventPayload)

	// Both should succeed (different consumer groups)
	if len(cmdSvc.calls) != 1 {
		t.Errorf("command handler should process, got %d calls", len(cmdSvc.calls))
	}
	if len(eventSvc.succeededCalls) != 1 {
		t.Errorf("event handler should process, got %d calls", len(eventSvc.succeededCalls))
	}
}

func TestGatewayEventsHandler_PropagatesError(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockPaymentGatewayEventHandler{succeedErr: errors.New("db down")}
	handler := newGatewayEventsHandler(svc, store)
	ctx := ctxWithMessageID("msg_gateway_event_err")

	msg := GatewayEventV1{
		Type:      TypeGatewayChargeSucceeded,
		PaymentID: "pay_err",
		ChargeID:  "charge_err",
	}
	payload, _ := json.Marshal(msg)

	err := handler(ctx, payload)
	if err == nil {
		t.Fatalf("expected error to propagate, got nil")
	}
}

func TestGatewayCommandHandler_UsesHeaderMessageID(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockGatewayCommandService{}
	handler := newGatewayCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_header_only")

	msg := GatewayChargeRequestedV1{
		Type:      TypeGatewayChargeRequested,
		PaymentID: "pay_123",
		Amount:    100,
		Currency:  "USD",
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

func TestGatewayCommandHandler_InvalidPayload_IsPoison(t *testing.T) {
	store := newMockProcessedStore()
	svc := &mockGatewayCommandService{}
	handler := newGatewayCommandHandler(svc, store)

	err := handler(context.Background(), []byte(`{`))
	if !errtax.IsPoison(err) {
		t.Fatalf("expected poison error, got %v", err)
	}
}

func TestGatewayCommandHandler_IdempotencyFailure_IsRetryable(t *testing.T) {
	store := &mockProcessedStore{
		marked: make(map[string]bool),
		err:    errors.New("store unavailable"),
	}
	svc := &mockGatewayCommandService{}
	handler := newGatewayCommandHandler(svc, store)
	ctx := ctxWithMessageID("msg_123")

	msg := GatewayChargeRequestedV1{
		Type:      TypeGatewayChargeRequested,
		PaymentID: "pay_123",
		Amount:    1000,
		Currency:  "USD",
	}
	payload, _ := json.Marshal(msg)

	err := handler(ctx, payload)
	if !errtax.IsRetryable(err) {
		t.Fatalf("expected retryable error, got %v", err)
	}
}
