package payments

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

// ========================================
// Tests de RequestPayment
// ========================================

func TestRequestPayment_ShouldCreatePaymentAndPublishEvent(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})

	input := RequestPaymentInput{
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
	}

	// Act
	paymentID, err := svc.RequestPayment(context.Background(), input)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if paymentID == "" {
		t.Fatal("expected payment ID, got empty string")
	}

	// Verificar que se creó el pago en DB
	payment, err := repo.GetByID(context.Background(), paymentID)
	if err != nil {
		t.Fatalf("expected payment to be created, got error: %v", err)
	}

	if payment.Status != domain.PaymentStatusPending {
		t.Errorf("expected status PENDING, got: %s", payment.Status)
	}

	if payment.UserID != input.UserID {
		t.Errorf("expected UserID %s, got: %s", input.UserID, payment.UserID)
	}

	if payment.AmountMinor != input.AmountMinor {
		t.Errorf("expected AmountMinor %d, got: %d", input.AmountMinor, payment.AmountMinor)
	}

	// Verificar que se publicó el evento PaymentRequested
	if len(paymentCmdPub.events) != 1 {
		t.Fatalf("expected 1 event published, got: %d", len(paymentCmdPub.events))
	}
}

func TestRequestPayment_ShouldCommitPaymentAndPendingOutboxEvent(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	outbox := &mockPaymentOutboxRecorder{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})
	svc.txm = &mockPaymentTxManager{
		repo:   repo,
		outbox: outbox,
	}

	input := RequestPaymentInput{
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
	}

	// Act
	paymentID, err := svc.RequestPayment(context.Background(), input)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if paymentID == "" {
		t.Fatal("expected payment ID, got empty string")
	}

	payment, err := repo.GetByID(context.Background(), paymentID)
	if err != nil {
		t.Fatalf("expected payment to be created, got error: %v", err)
	}

	if payment.Status != domain.PaymentStatusPending {
		t.Fatalf("expected payment status PENDING, got: %s", payment.Status)
	}

	if len(paymentCmdPub.events) != 1 {
		t.Fatalf("expected 1 event published, got: %d", len(paymentCmdPub.events))
	}

	if len(outbox.events) != 1 {
		t.Fatalf("expected 1 pending outbox event for RequestPayment, got: %d", len(outbox.events))
	}
}

func TestRequestPayment_ShouldRollbackWhenOutboxWriteFails(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	outbox := &mockPaymentOutboxWriter{failErr: errors.New("outbox unavailable")}
	txm := &mockPaymentTxManager{
		repo:   repo,
		outbox: outbox,
	}
	svc := NewPaymentsService(repo, nil, &mockPaymentCommandPublisher{}, &mockWalletCommandPublisher{}, &mockGatewayCommandPublisher{}, &mockPaymentEventPublisher{}, &mockLogger{}, &mockMetrics{})
	svc.txm = txm

	input := RequestPaymentInput{
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
	}

	// Act
	_, err := svc.RequestPayment(context.Background(), input)

	// Assert
	if err == nil {
		t.Fatal("expected error when outbox write fails, got nil")
	}

	if !txm.doCalled {
		t.Fatal("expected payment transaction manager to be used")
	}

	if len(repo.payments) != 0 {
		t.Fatalf("expected no payment to be persisted after outbox failure, got: %d", len(repo.payments))
	}

	if outbox.createCalls != 1 {
		t.Fatalf("expected one outbox write attempt, got: %d", outbox.createCalls)
	}
}

func TestRequestPayment_ShouldPreserveStateAndOutbox_WhenPublishFailsAfterCommit(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{failErr: errors.New("publisher unavailable")}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	outbox := &mockPaymentOutboxRecorder{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})
	svc.txm = &mockPaymentTxManager{
		repo:   repo,
		outbox: outbox,
	}

	input := RequestPaymentInput{
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
	}

	// Act
	_, err := svc.RequestPayment(context.Background(), input)

	// Assert
	if err == nil {
		t.Fatal("expected error when publish fails after commit, got nil")
	}

	if len(repo.payments) != 1 {
		t.Fatalf("expected one committed payment to remain visible, got: %d", len(repo.payments))
	}

	var payment *domain.Payment
	for _, p := range repo.payments {
		payment = p
		break
	}

	if payment.Status != domain.PaymentStatusPending {
		t.Fatalf("expected payment status PENDING after publish failure, got: %s", payment.Status)
	}

	if len(outbox.events) != 1 {
		t.Fatalf("expected committed pending outbox event to remain visible, got: %d", len(outbox.events))
	}

	if len(paymentCmdPub.events) != 1 {
		t.Fatalf("expected publish attempt to be recorded, got: %d", len(paymentCmdPub.events))
	}
}

func TestRequestPayment_ShouldReturnError_WhenRepoFails(t *testing.T) {
	// Arrange
	repo := &mockFailingRepo{}
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})

	input := RequestPaymentInput{
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
	}

	// Act
	_, err := svc.RequestPayment(context.Background(), input)

	// Assert
	if err == nil {
		t.Fatal("expected error when repo fails, got nil")
	}
}

// ========================================
// Tests de GetPayment
// ========================================

func TestGetPayment_ShouldReturnPayment_WhenExists(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})

	// Crear un pago primero
	paymentID := domain.PaymentID("pay-123")
	payment := &domain.Payment{
		ID:          paymentID,
		UserID:      "user-123",
		WalletID:    "wallet-456",
		ServiceID:   "service-789",
		AmountMinor: 10000,
		Currency:    "MXN",
		Status:      domain.PaymentStatusPending,
	}
	repo.Create(context.Background(), payment)

	// Act
	retrieved, err := svc.GetPayment(context.Background(), paymentID)

	// Assert
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if retrieved.ID != paymentID {
		t.Errorf("expected payment ID %s, got: %s", paymentID, retrieved.ID)
	}

	if retrieved.UserID != "user-123" {
		t.Errorf("expected UserID user-123, got: %s", retrieved.UserID)
	}
}

func TestGetPayment_ShouldReturnError_WhenNotFound(t *testing.T) {
	// Arrange
	repo := newInMemoryRepo()
	paymentCmdPub := &mockPaymentCommandPublisher{}
	walletCmdPub := &mockWalletCommandPublisher{}
	gatewayCmdPub := &mockGatewayCommandPublisher{}
	paymentEventPub := &mockPaymentEventPublisher{}
	svc := NewPaymentsService(repo, nil, paymentCmdPub, walletCmdPub, gatewayCmdPub, paymentEventPub, &mockLogger{}, &mockMetrics{})

	// Act
	_, err := svc.GetPayment(context.Background(), "non-existent-id")

	// Assert
	if err == nil {
		t.Fatal("expected error when payment not found, got nil")
	}
}

type mockPaymentOutboxRecorder struct {
	events []OutboxEvent
}

func (m *mockPaymentOutboxRecorder) CreateOutboxEvent(ctx context.Context, event OutboxEvent) error {
	m.events = append(m.events, event)
	return nil
}

type mockPaymentOutboxWriter struct {
	createCalls int
	events      []OutboxEvent
	failErr     error
}

func (m *mockPaymentOutboxWriter) CreateOutboxEvent(ctx context.Context, event OutboxEvent) error {
	m.createCalls++
	m.events = append(m.events, event)
	return m.failErr
}

type mockPaymentTx struct {
	repo   *inMemoryRepo
	outbox OutboxWriter
}

func (t *mockPaymentTx) Payments() Repository {
	return t.repo
}

func (t *mockPaymentTx) Outbox() OutboxWriter {
	return t.outbox
}

type mockPaymentTxManager struct {
	repo     *inMemoryRepo
	outbox   OutboxWriter
	doCalled bool
}

func (m *mockPaymentTxManager) Do(ctx context.Context, fn func(tx Tx) error) error {
	m.doCalled = true
	txRepo := m.repo.clone()
	tx := &mockPaymentTx{
		repo:   txRepo,
		outbox: m.outbox,
	}
	if err := fn(tx); err != nil {
		return err
	}
	m.repo.payments = txRepo.payments
	return nil
}

func (r *inMemoryRepo) clone() *inMemoryRepo {
	cp := newInMemoryRepo()
	for id, payment := range r.payments {
		p := *payment
		cp.payments[id] = &p
	}
	return cp
}

// ========================================
// Mock Repositories
// ========================================

type inMemoryRepo struct {
	payments map[domain.PaymentID]*domain.Payment
}

func newInMemoryRepo() *inMemoryRepo {
	return &inMemoryRepo{
		payments: make(map[domain.PaymentID]*domain.Payment),
	}
}

func (r *inMemoryRepo) Create(ctx context.Context, p *domain.Payment) error {
	r.payments[p.ID] = p
	return nil
}

func (r *inMemoryRepo) Update(ctx context.Context, p *domain.Payment) error {
	r.payments[p.ID] = p
	return nil
}

func (r *inMemoryRepo) GetByID(ctx context.Context, id domain.PaymentID) (*domain.Payment, error) {
	p, ok := r.payments[id]
	if !ok {
		return nil, fmt.Errorf("payment not found: %s", id)
	}
	return p, nil
}

func (r *inMemoryRepo) GetByChargeID(ctx context.Context, chargeID string) (*domain.Payment, error) {
	for _, p := range r.payments {
		if p.GatewayChargeID == chargeID {
			return p, nil
		}
	}
	return nil, fmt.Errorf("payment not found with charge_id: %s", chargeID)
}

// Mock repo que falla siempre
type mockFailingRepo struct{}

func (r *mockFailingRepo) Create(ctx context.Context, p *domain.Payment) error {
	return fmt.Errorf("database error")
}

func (r *mockFailingRepo) Update(ctx context.Context, p *domain.Payment) error {
	return fmt.Errorf("database error")
}

func (r *mockFailingRepo) GetByID(ctx context.Context, id domain.PaymentID) (*domain.Payment, error) {
	return nil, fmt.Errorf("payment not found")
}

func (r *mockFailingRepo) GetByChargeID(ctx context.Context, chargeID string) (*domain.Payment, error) {
	return nil, fmt.Errorf("payment not found")
}

// ========================================
// Mock Publishers
// ========================================

type mockPaymentCommandPublisher struct {
	events  []interface{}
	failErr error
}

func (m *mockPaymentCommandPublisher) PublishPaymentRequested(ctx context.Context, evt PaymentRequested) error {
	m.events = append(m.events, evt)
	return m.failErr
}

type mockWalletCommandPublisher struct {
	events []interface{}
}

func (m *mockWalletCommandPublisher) PublishWalletDebitRequested(ctx context.Context, evt WalletDebitRequested) error {
	m.events = append(m.events, evt)
	return nil
}

type mockGatewayCommandPublisher struct {
	events []interface{}
}

func (m *mockGatewayCommandPublisher) PublishGatewayChargeRequested(ctx context.Context, evt GatewayChargeRequested) error {
	m.events = append(m.events, evt)
	return nil
}

type mockPaymentEventPublisher struct {
	failedEvents    []PaymentFailed
	completedEvents []PaymentCompleted
}

func (m *mockPaymentEventPublisher) PublishPaymentFailed(ctx context.Context, evt PaymentFailed) error {
	m.failedEvents = append(m.failedEvents, evt)
	return nil
}

func (m *mockPaymentEventPublisher) PublishPaymentCompleted(ctx context.Context, evt PaymentCompleted) error {
	m.completedEvents = append(m.completedEvents, evt)
	return nil
}

// ========================================
// Mock Logger & Metrics
// ========================================

type mockLogger struct{}

func (m *mockLogger) With(kv ...any) Logger       { return m }
func (m *mockLogger) Info(msg string, kv ...any)  {}
func (m *mockLogger) Error(msg string, kv ...any) {}

type mockMetrics struct{}

func (m *mockMetrics) IncCounter(name string, tags map[string]string, delta float64)       {}
func (m *mockMetrics) ObserveHistogram(name string, tags map[string]string, value float64) {}
