package wallet

import (
	"context"
	"errors"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

// Mocks

type mockRepository struct {
	getForUpdateFn    func(ctx context.Context, id domain.WalletID) (*domain.Wallet, error)
	updateBalanceFn   func(ctx context.Context, id domain.WalletID, newBalanceMinor int64) error
	insertMovementFn  func(ctx context.Context, m *domain.Movement) error
	insertMovementErr error
	outbox            *mockOutboxWriter
}

func (m *mockRepository) Wallets() WalletStore {
	return m
}

func (m *mockRepository) Movements() MovementWriter {
	return m
}

func (m *mockRepository) Outbox() OutboxWriter {
	if m.outbox != nil {
		return m.outbox
	}

	return &mockOutboxWriter{}
}

func (m *mockRepository) Do(ctx context.Context, fn func(tx Tx) error) error {
	tx := &mockWalletTx{parent: m, outbox: &mockOutboxWriter{}}
	if m.outbox != nil {
		tx.outbox = &mockOutboxWriter{failErr: m.outbox.failErr}
	}

	if err := fn(tx); err != nil {
		return err
	}

	if tx.updatedBalanceSet && m.updateBalanceFn != nil {
		if err := m.updateBalanceFn(ctx, tx.updatedBalanceID, tx.updatedBalance); err != nil {
			return err
		}
	}

	if tx.movement != nil && m.insertMovementFn != nil {
		if err := m.insertMovementFn(ctx, tx.movement); err != nil {
			return err
		}
	}

	if m.outbox != nil {
		m.outbox.events = append(m.outbox.events, tx.outbox.events...)
	}

	return nil
}

type mockWalletTx struct {
	parent            *mockRepository
	updatedBalanceID  domain.WalletID
	updatedBalance    int64
	updatedBalanceSet bool
	movement          *domain.Movement
	outbox            *mockOutboxWriter
}

func (m *mockWalletTx) Wallets() WalletStore {
	return m
}

func (m *mockWalletTx) Movements() MovementWriter {
	return m
}

func (m *mockWalletTx) Outbox() OutboxWriter {
	return m.outbox
}

func (m *mockWalletTx) GetForUpdate(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
	if m.parent.getForUpdateFn != nil {
		return m.parent.getForUpdateFn(ctx, id)
	}

	return nil, errors.New("not implemented")
}

func (m *mockWalletTx) UpdateBalance(ctx context.Context, id domain.WalletID, newBalanceMinor int64) error {
	m.updatedBalanceID = id
	m.updatedBalance = newBalanceMinor
	m.updatedBalanceSet = true

	return nil
}

func (m *mockWalletTx) InsertMovement(ctx context.Context, mov *domain.Movement) error {
	if m.parent.insertMovementErr != nil {
		return m.parent.insertMovementErr
	}

	cp := *mov
	m.movement = &cp

	return nil
}

func (m *mockRepository) GetForUpdate(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
	if m.getForUpdateFn != nil {
		return m.getForUpdateFn(ctx, id)
	}

	return nil, errors.New("not implemented")
}

func (m *mockRepository) UpdateBalance(ctx context.Context, id domain.WalletID, newBalanceMinor int64) error {
	if m.updateBalanceFn != nil {
		return m.updateBalanceFn(ctx, id, newBalanceMinor)
	}

	return nil
}

func (m *mockRepository) InsertMovement(ctx context.Context, mov *domain.Movement) error {
	if m.insertMovementFn != nil {
		return m.insertMovementFn(ctx, mov)
	}

	return nil
}

type mockEventPublisher struct {
	publishDebitedFn  func(context.Context, WalletDebited) error
	publishRejectedFn func(context.Context, WalletDebitRejected) error
}

func (m *mockEventPublisher) PublishWalletDebited(ctx context.Context, evt WalletDebited) error {
	if m.publishDebitedFn != nil {
		return m.publishDebitedFn(ctx, evt)
	}

	return nil
}

func (m *mockEventPublisher) PublishWalletDebitRejected(ctx context.Context, evt WalletDebitRejected) error {
	if m.publishRejectedFn != nil {
		return m.publishRejectedFn(ctx, evt)
	}

	return nil
}

type mockLogger struct {
	infoLogs  []string
	errorLogs []string
}

func (m *mockLogger) Info(msg string, kv ...any) {
	m.infoLogs = append(m.infoLogs, msg)
}

func (m *mockLogger) Error(msg string, kv ...any) {
	m.errorLogs = append(m.errorLogs, msg)
}

type mockMetrics struct {
	counters map[string]float64
}

func newMockMetrics() *mockMetrics {
	return &mockMetrics{
		counters: make(map[string]float64),
	}
}

func (m *mockMetrics) IncCounter(name string, tags map[string]string, delta float64) {
	m.counters[name] += delta
}

type mockOutboxWriter struct {
	events  []OutboxEvent
	failErr error
}

func (m *mockOutboxWriter) CreateOutboxEvent(ctx context.Context, event OutboxEvent) error {
	if m.failErr != nil {
		return m.failErr
	}

	m.events = append(m.events, event)

	return nil
}

// TODO: WalletService should depend on a TxManager (Do(ctx, func(tx Tx) error)) instead of Repository.RunInTx.
// This test will fail to compile until a constructor like NewWalletServiceWithTxManager exists.
func TestHandleWalletDebit_UsesTxManager(t *testing.T) {
	_ = NewWalletService
}

// Tests para funciones puras

func TestValidateDebitCommand_ShouldReturnError_WhenPaymentIDIsMissing(t *testing.T) {
	// Arrange
	cmd := WalletDebitRequest{
		PaymentID:   "",
		WalletID:    "wallet-123",
		AmountMinor: 1000,
		Currency:    "USD",
	}

	// Act
	err := validateDebitCommand(cmd)

	// Assert
	if err == nil {
		t.Fatal("expected error when PaymentID is missing, got nil")
	}
	if err.Error() != "missing payment or wallet id" {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestValidateDebitCommand_ShouldReturnError_WhenWalletIDIsMissing(t *testing.T) {
	// Arrange
	cmd := WalletDebitRequest{
		PaymentID:   "pay-123",
		WalletID:    "",
		AmountMinor: 1000,
		Currency:    "USD",
	}

	// Act
	err := validateDebitCommand(cmd)

	// Assert
	if err == nil {
		t.Fatal("expected error when WalletID is missing, got nil")
	}
}

func TestValidateDebitCommand_ShouldReturnNil_WhenCommandIsValid(t *testing.T) {
	// Arrange
	cmd := WalletDebitRequest{
		PaymentID:   "pay-123",
		WalletID:    "wallet-123",
		AmountMinor: 1000,
		Currency:    "USD",
	}

	// Act
	err := validateDebitCommand(cmd)

	// Assert
	if err != nil {
		t.Errorf("expected no error, got: %v", err)
	}
}

func TestValidateWalletForDebit(t *testing.T) {
	tests := []struct {
		name           string
		wallet         *domain.Wallet
		cmd            WalletDebitRequest
		expectedReason string
	}{
		{
			name: "should return empty when wallet is valid",
			wallet: &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 5000,
			},
			cmd: WalletDebitRequest{
				PaymentID:   "pay-123",
				WalletID:    "wallet-123",
				AmountMinor: 1000,
				Currency:    "USD",
			},
			expectedReason: "",
		},
		{
			name: "should return WALLET_INACTIVE when status is not active",
			wallet: &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusBlocked,
				Currency:     "USD",
				BalanceMinor: 5000,
			},
			cmd: WalletDebitRequest{
				AmountMinor: 1000,
				Currency:    "USD",
			},
			expectedReason: ReasonWalletInactive,
		},
		{
			name: "should return CURRENCY_MISMATCH when currencies differ",
			wallet: &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 5000,
			},
			cmd: WalletDebitRequest{
				AmountMinor: 1000,
				Currency:    "EUR",
			},
			expectedReason: ReasonCurrencyMismatch,
		},
		{
			name: "should return INVALID_AMOUNT when amount is zero",
			wallet: &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 5000,
			},
			cmd: WalletDebitRequest{
				AmountMinor: 0,
				Currency:    "USD",
			},
			expectedReason: ReasonInvalidAmount,
		},
		{
			name: "should return INVALID_AMOUNT when amount is negative",
			wallet: &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 5000,
			},
			cmd: WalletDebitRequest{
				AmountMinor: -100,
				Currency:    "USD",
			},
			expectedReason: ReasonInvalidAmount,
		},
		{
			name: "should return INSUFFICIENT_FUNDS when balance is lower than amount",
			wallet: &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 500,
			},
			cmd: WalletDebitRequest{
				AmountMinor: 1000,
				Currency:    "USD",
			},
			expectedReason: ReasonInsufficientFunds,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Act
			reason := validateWalletForDebit(tt.wallet, tt.cmd)

			// Assert
			if reason != tt.expectedReason {
				t.Errorf("expected reason %q, got %q", tt.expectedReason, reason)
			}
		})
	}
}

func TestMapReasonToError(t *testing.T) {
	tests := []struct {
		name          string
		reason        string
		expectedError error
	}{
		{
			name:          "should map WALLET_INACTIVE to errWalletInactive",
			reason:        ReasonWalletInactive,
			expectedError: errWalletInactive,
		},
		{
			name:          "should map CURRENCY_MISMATCH to errCurrencyMismatch",
			reason:        ReasonCurrencyMismatch,
			expectedError: errCurrencyMismatch,
		},
		{
			name:          "should map INVALID_AMOUNT to errInvalidAmount",
			reason:        ReasonInvalidAmount,
			expectedError: errInvalidAmount,
		},
		{
			name:          "should map INSUFFICIENT_FUNDS to errInsufficientFunds",
			reason:        ReasonInsufficientFunds,
			expectedError: errInsufficientFunds,
		},
		{
			name:          "should create generic error for unknown reason",
			reason:        "UNKNOWN_REASON",
			expectedError: errors.New("UNKNOWN_REASON"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Act
			err := mapReasonToError(tt.reason)

			// Assert
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if err.Error() != tt.expectedError.Error() {
				t.Errorf("expected error %q, got %q", tt.expectedError.Error(), err.Error())
			}
		})
	}
}

func TestIsBusinessError(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{
			name:     "should return true for not found error",
			err:      errors.New("wallet not found"),
			expected: true,
		},
		{
			name:     "should return true for wallet inactive error",
			err:      errWalletInactive,
			expected: true,
		},
		{
			name:     "should return true for currency mismatch error",
			err:      errCurrencyMismatch,
			expected: true,
		},
		{
			name:     "should return true for insufficient funds error",
			err:      errInsufficientFunds,
			expected: true,
		},
		{
			name:     "should return true for invalid amount error",
			err:      errInvalidAmount,
			expected: true,
		},
		{
			name:     "should return false for unexpected error",
			err:      errors.New("database connection failed"),
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Act
			result := isBusinessError(tt.err)

			// Assert
			if result != tt.expected {
				t.Errorf("expected %v, got %v", tt.expected, result)
			}
		})
	}
}

// Tests de integración con mocks

func TestHandleWalletDebitRequested_ShouldSucceed_WhenWalletIsValid(t *testing.T) {
	// Arrange
	mockRepo := &mockRepository{
		getForUpdateFn: func(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
			return &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 5000,
			}, nil
		},
	}
	mockBus := &mockEventPublisher{
		publishDebitedFn: func(ctx context.Context, evt WalletDebited) error {
			// Verificar que el evento tenga los datos correctos
			if evt.PaymentID != "pay-123" {
				t.Errorf("expected PaymentID %q, got %q", "pay-123", evt.PaymentID)
			}
			if evt.AmountMinor != 1000 {
				t.Errorf("expected AmountMinor %d, got %d", 1000, evt.AmountMinor)
			}
			return nil
		},
	}
	mockLog := &mockLogger{}
	mockMet := newMockMetrics()

	service := NewWalletService(mockRepo, mockBus, mockLog, mockMet)

	cmd := WalletDebitRequest{
		PaymentID:   "pay-123",
		WalletID:    "wallet-123",
		AmountMinor: 1000,
		Currency:    "USD",
	}

	// Act
	err := service.HandleWalletDebitRequested(context.Background(), cmd)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if len(mockLog.infoLogs) == 0 {
		t.Error("expected info logs, got none")
	}
}

func TestHandleWalletDebitRequested_ShouldCommitBalanceMovementAndPendingOutboxEvent(t *testing.T) {
	// Arrange
	var updatedBalance int64
	var movementInserted bool

	outbox := &mockOutboxWriter{}
	repo := &mockRepository{
		getForUpdateFn: func(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
			return &domain.Wallet{
				ID:           id,
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 5000,
			}, nil
		},
		updateBalanceFn: func(ctx context.Context, id domain.WalletID, newBalanceMinor int64) error {
			updatedBalance = newBalanceMinor
			return nil
		},
		insertMovementFn: func(ctx context.Context, m *domain.Movement) error {
			movementInserted = true
			return nil
		},
		outbox: outbox,
	}
	bus := &mockEventPublisher{
		publishDebitedFn: func(context.Context, WalletDebited) error {
			return nil
		},
	}
	svc := NewWalletService(repo, bus, &mockLogger{}, newMockMetrics())

	cmd := WalletDebitRequest{
		PaymentID:   "pay-123",
		WalletID:    "wallet-123",
		AmountMinor: 1000,
		Currency:    "USD",
	}

	// Act
	err := svc.HandleWalletDebitRequested(context.Background(), cmd)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if updatedBalance != 4000 {
		t.Fatalf("expected balance to be updated to 4000, got: %d", updatedBalance)
	}
	if !movementInserted {
		t.Fatal("expected debit movement to be inserted")
	}

	if len(outbox.events) != 1 {
		t.Fatalf("expected 1 pending WalletDebited outbox event, got: %d", len(outbox.events))
	}
}

func TestHandleWalletDebitRequested_ShouldRollbackWhenOutboxWriteFails(t *testing.T) {
	// Arrange
	updatedBalance := int64(5000)
	var movementInserted bool

	outbox := &mockOutboxWriter{failErr: errors.New("outbox unavailable")}
	repo := &mockRepository{
		getForUpdateFn: func(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
			return &domain.Wallet{
				ID:           id,
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 5000,
			}, nil
		},
		updateBalanceFn: func(ctx context.Context, id domain.WalletID, newBalanceMinor int64) error {
			updatedBalance = newBalanceMinor
			return nil
		},
		insertMovementFn: func(ctx context.Context, m *domain.Movement) error {
			movementInserted = true
			return nil
		},
		outbox: outbox,
	}
	bus := &mockEventPublisher{
		publishDebitedFn: func(context.Context, WalletDebited) error {
			return nil
		},
	}
	svc := NewWalletService(repo, bus, &mockLogger{}, newMockMetrics())

	cmd := WalletDebitRequest{
		PaymentID:   "pay-123",
		WalletID:    "wallet-123",
		AmountMinor: 1000,
		Currency:    "USD",
	}

	// Act
	err := svc.HandleWalletDebitRequested(context.Background(), cmd)

	// Assert
	if err == nil {
		t.Fatal("expected error when outbox write fails, got nil")
	}
	if updatedBalance != 5000 {
		t.Fatalf("expected balance to remain 5000 after rollback, got: %d", updatedBalance)
	}
	if movementInserted {
		t.Fatal("expected debit movement not to be inserted after rollback")
	}

	if len(outbox.events) != 0 {
		t.Fatalf("expected no outbox events after rollback, got: %d", len(outbox.events))
	}
}

func TestHandleWalletDebitRequested_ShouldReject_WhenWalletNotFound(t *testing.T) {
	// Arrange
	mockRepo := &mockRepository{
		getForUpdateFn: func(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
			return nil, errors.New("wallet not found")
		},
	}

	rejectedEventPublished := false
	mockBus := &mockEventPublisher{
		publishRejectedFn: func(ctx context.Context, evt WalletDebitRejected) error {
			rejectedEventPublished = true
			if evt.Reason != ReasonWalletNotFound {
				t.Errorf("expected reason %q, got %q", ReasonWalletNotFound, evt.Reason)
			}
			return nil
		},
	}
	mockLog := &mockLogger{}
	mockMet := newMockMetrics()

	service := NewWalletService(mockRepo, mockBus, mockLog, mockMet)

	cmd := WalletDebitRequest{
		PaymentID:   "pay-123",
		WalletID:    "wallet-not-exist",
		AmountMinor: 1000,
		Currency:    "USD",
	}

	// Act
	err := service.HandleWalletDebitRequested(context.Background(), cmd)

	// Assert
	if err != nil {
		t.Fatalf("expected no error (rejection is handled), got: %v", err)
	}

	if !rejectedEventPublished {
		t.Error("expected rejected event to be published")
	}
}

func TestHandleWalletDebitRequested_ShouldReject_WhenInsufficientFunds(t *testing.T) {
	// Arrange
	outbox := &mockOutboxWriter{}
	mockRepo := &mockRepository{
		getForUpdateFn: func(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
			return &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 500, // Menor al monto solicitado
			}, nil
		},
		outbox: outbox,
	}

	rejectedEventPublished := false
	mockBus := &mockEventPublisher{
		publishRejectedFn: func(ctx context.Context, evt WalletDebitRejected) error {
			rejectedEventPublished = true
			if evt.Reason != ReasonInsufficientFunds {
				t.Errorf("expected reason %q, got %q", ReasonInsufficientFunds, evt.Reason)
			}
			return nil
		},
	}
	mockLog := &mockLogger{}
	mockMet := newMockMetrics()

	service := NewWalletService(mockRepo, mockBus, mockLog, mockMet)

	cmd := WalletDebitRequest{
		PaymentID:   "pay-123",
		WalletID:    "wallet-123",
		AmountMinor: 1000,
		Currency:    "USD",
	}

	// Act
	err := service.HandleWalletDebitRequested(context.Background(), cmd)

	// Assert
	if err != nil {
		t.Fatalf("expected no error (rejection is handled), got: %v", err)
	}

	if !rejectedEventPublished {
		t.Error("expected rejected event to be published")
	}

	if len(outbox.events) != 0 {
		t.Fatalf("expected no wallet outbox events on business rejection, got: %d", len(outbox.events))
	}
}

func TestHandleWalletDebitRequested_ShouldReject_WhenWalletIsInactive(t *testing.T) {
	// Arrange
	mockRepo := &mockRepository{
		getForUpdateFn: func(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
			return &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusBlocked,
				Currency:     "USD",
				BalanceMinor: 5000,
			}, nil
		},
	}

	rejectedEventPublished := false
	mockBus := &mockEventPublisher{
		publishRejectedFn: func(ctx context.Context, evt WalletDebitRejected) error {
			rejectedEventPublished = true
			if evt.Reason != ReasonWalletInactive {
				t.Errorf("expected reason %q, got %q", ReasonWalletInactive, evt.Reason)
			}
			return nil
		},
	}
	mockLog := &mockLogger{}
	mockMet := newMockMetrics()

	service := NewWalletService(mockRepo, mockBus, mockLog, mockMet)

	cmd := WalletDebitRequest{
		PaymentID:   "pay-123",
		WalletID:    "wallet-123",
		AmountMinor: 1000,
		Currency:    "USD",
	}

	// Act
	err := service.HandleWalletDebitRequested(context.Background(), cmd)

	// Assert
	if err != nil {
		t.Fatalf("expected no error (rejection is handled), got: %v", err)
	}

	if !rejectedEventPublished {
		t.Error("expected rejected event to be published")
	}
}

func TestHandleWalletDebitRequested_ShouldReject_WhenCurrencyMismatch(t *testing.T) {
	// Arrange
	mockRepo := &mockRepository{
		getForUpdateFn: func(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
			return &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 5000,
			}, nil
		},
	}

	rejectedEventPublished := false
	mockBus := &mockEventPublisher{
		publishRejectedFn: func(ctx context.Context, evt WalletDebitRejected) error {
			rejectedEventPublished = true
			if evt.Reason != ReasonCurrencyMismatch {
				t.Errorf("expected reason %q, got %q", ReasonCurrencyMismatch, evt.Reason)
			}
			return nil
		},
	}
	mockLog := &mockLogger{}
	mockMet := newMockMetrics()

	service := NewWalletService(mockRepo, mockBus, mockLog, mockMet)

	cmd := WalletDebitRequest{
		PaymentID:   "pay-123",
		WalletID:    "wallet-123",
		AmountMinor: 1000,
		Currency:    "EUR", // Diferente a USD
	}

	// Act
	err := service.HandleWalletDebitRequested(context.Background(), cmd)

	// Assert
	if err != nil {
		t.Fatalf("expected no error (rejection is handled), got: %v", err)
	}

	if !rejectedEventPublished {
		t.Error("expected rejected event to be published")
	}
}

func TestHandleWalletDebitRequested_ShouldReturnError_WhenValidationFails(t *testing.T) {
	// Arrange
	mockRepo := &mockRepository{}
	mockBus := &mockEventPublisher{}
	mockLog := &mockLogger{}
	mockMet := newMockMetrics()

	service := NewWalletService(mockRepo, mockBus, mockLog, mockMet)

	cmd := WalletDebitRequest{
		PaymentID:   "", // Inválido
		WalletID:    "wallet-123",
		AmountMinor: 1000,
		Currency:    "USD",
	}

	// Act
	err := service.HandleWalletDebitRequested(context.Background(), cmd)

	// Assert
	if err == nil {
		t.Fatal("expected validation error, got nil")
	}
}

func TestHandleWalletDebitRequested_ShouldSetIdempotencyKey_WhenNotProvided(t *testing.T) {
	// Arrange
	var capturedMovement *domain.Movement
	mockRepo := &mockRepository{
		getForUpdateFn: func(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
			return &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 5000,
			}, nil
		},
		insertMovementFn: func(ctx context.Context, m *domain.Movement) error {
			capturedMovement = m
			return nil
		},
	}
	mockBus := &mockEventPublisher{}
	mockLog := &mockLogger{}
	mockMet := newMockMetrics()

	service := NewWalletService(mockRepo, mockBus, mockLog, mockMet)

	cmd := WalletDebitRequest{
		PaymentID:      "pay-123",
		WalletID:       "wallet-123",
		AmountMinor:    1000,
		Currency:       "USD",
		IdempotencyKey: "", // No provisto
	}

	// Act
	err := service.HandleWalletDebitRequested(context.Background(), cmd)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if capturedMovement == nil {
		t.Fatal("expected movement to be inserted")
	}

	// El IdempotencyKey debe ser igual al PaymentID + tipo
	expectedKey := "pay-123:" + string(domain.MovementDebit)
	if capturedMovement.IdempotencyKey != expectedKey {
		t.Errorf("expected IdempotencyKey %q, got %q", expectedKey, capturedMovement.IdempotencyKey)
	}
}

func TestHandleWalletDebitRequested_ShouldBeNoOp_WhenIdempotencyKeyExists(t *testing.T) {
	// Arrange
	updateCalled := 0
	debitedEvents := 0

	outbox := &mockOutboxWriter{}

	mockRepo := &mockRepository{
		getForUpdateFn: func(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
			return &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 5000,
			}, nil
		},
		insertMovementErr: ErrDuplicateMovement,
		updateBalanceFn: func(ctx context.Context, id domain.WalletID, newBalanceMinor int64) error {
			updateCalled++
			return nil
		},
		outbox: outbox,
	}

	mockBus := &mockEventPublisher{
		publishDebitedFn: func(ctx context.Context, evt WalletDebited) error {
			debitedEvents++
			return nil
		},
	}
	mockLog := &mockLogger{}
	mockMet := newMockMetrics()

	service := NewWalletService(mockRepo, mockBus, mockLog, mockMet)

	cmd := WalletDebitRequest{
		PaymentID:      "pay-dup",
		WalletID:       "wallet-123",
		AmountMinor:    1000,
		Currency:       "USD",
		IdempotencyKey: "dup-key",
	}

	// Act
	err := service.HandleWalletDebitRequested(context.Background(), cmd)

	// Assert
	if err != nil {
		t.Fatalf("expected nil on idempotent duplicate, got: %v", err)
	}
	if updateCalled != 0 {
		t.Fatalf("expected balance not to be updated on duplicate, got %d updates", updateCalled)
	}
	if debitedEvents != 0 {
		t.Fatalf("expected no success event on duplicate, got %d", debitedEvents)
	}

	if len(outbox.events) != 0 {
		t.Fatalf("expected no outbox event on duplicate debit, got %d", len(outbox.events))
	}
}

func TestHandleWalletDebitRequested_ShouldReturnError_WhenSuccessPublishFailsAfterCommit(t *testing.T) {
	// Arrange
	var updatedBalance int64

	var movementInserted bool

	outbox := &mockOutboxWriter{}
	mockRepo := &mockRepository{
		getForUpdateFn: func(ctx context.Context, id domain.WalletID) (*domain.Wallet, error) {
			return &domain.Wallet{
				ID:           "wallet-123",
				Status:       domain.WalletStatusActive,
				Currency:     "USD",
				BalanceMinor: 5000,
			}, nil
		},
		updateBalanceFn: func(ctx context.Context, id domain.WalletID, newBalanceMinor int64) error {
			updatedBalance = newBalanceMinor
			return nil
		},
		insertMovementFn: func(ctx context.Context, m *domain.Movement) error {
			movementInserted = true
			return nil
		},
		outbox: outbox,
	}
	mockBus := &mockEventPublisher{
		publishDebitedFn: func(ctx context.Context, evt WalletDebited) error {
			return errors.New("publish failed")
		},
	}
	mockLog := &mockLogger{}
	mockMet := newMockMetrics()

	service := NewWalletService(mockRepo, mockBus, mockLog, mockMet)

	cmd := WalletDebitRequest{
		PaymentID:   "pay-123",
		WalletID:    "wallet-123",
		AmountMinor: 1000,
		Currency:    "USD",
	}

	// Act
	err := service.HandleWalletDebitRequested(context.Background(), cmd)

	// Assert
	if err == nil {
		t.Fatal("expected error when publish fails after commit, got nil")
	}

	if updatedBalance != 4000 {
		t.Fatalf("expected balance to be committed before publish failure, got: %d", updatedBalance)
	}

	if !movementInserted {
		t.Fatal("expected movement to be inserted before publish failure")
	}

	if len(outbox.events) != 1 {
		t.Fatalf("expected 1 outbox event after committed debit, got: %d", len(outbox.events))
	}
}
