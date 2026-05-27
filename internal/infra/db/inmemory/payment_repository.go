package inmemory

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	ucpay "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
)

// PaymentsRepository es una implementación en memoria para pruebas/desarrollo.
type PaymentsRepository struct {
	mu      sync.RWMutex
	storage map[domain.PaymentID]*domain.Payment
	outbox  map[string]ucpay.OutboxEvent
}

type paymentTx struct {
	repo   *paymentTxRepository
	outbox *paymentTxOutboxWriter
}

type paymentTxRepository struct {
	storage map[domain.PaymentID]*domain.Payment
}

type paymentTxOutboxWriter struct {
	events map[string]ucpay.OutboxEvent
}

func NewPaymentsRepository() *PaymentsRepository {
	return &PaymentsRepository{
		storage: make(map[domain.PaymentID]*domain.Payment),
		outbox:  make(map[string]ucpay.OutboxEvent),
	}
}

// Do ejecuta operaciones dentro de una sección crítica para simular una transacción.
func (r *PaymentsRepository) Do(ctx context.Context, fn func(tx ucpay.Tx) error) error {
	r.mu.Lock()
	txRepo := &paymentTxRepository{storage: clonePaymentStorage(r.storage)}
	txOutbox := &paymentTxOutboxWriter{events: clonePaymentOutbox(r.outbox)}
	r.mu.Unlock()

	if err := fn(&paymentTx{repo: txRepo, outbox: txOutbox}); err != nil {
		return err
	}

	r.mu.Lock()
	r.storage = txRepo.storage
	r.outbox = txOutbox.events
	r.mu.Unlock()
	return nil
}

func (r *PaymentsRepository) Create(_ context.Context, p *domain.Payment) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, exists := r.storage[p.ID]; exists {
		return errors.New("payment already exists")
	}
	now := time.Now().UTC()
	p.CreatedAt = now
	p.UpdatedAt = now
	// Guardar una copia para evitar aliasing accidental.
	cp := *p
	r.storage[p.ID] = &cp
	return nil
}

func (t *paymentTxRepository) Create(_ context.Context, p *domain.Payment) error {
	if _, exists := t.storage[p.ID]; exists {
		return errors.New("payment already exists")
	}
	now := time.Now().UTC()
	p.CreatedAt = now
	p.UpdatedAt = now
	cp := *p
	t.storage[p.ID] = &cp
	return nil
}

func (r *PaymentsRepository) GetByID(_ context.Context, id domain.PaymentID) (*domain.Payment, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, ok := r.storage[id]
	if !ok {
		return nil, fmt.Errorf("payment not found: %s", id)
	}
	cp := *p
	return &cp, nil
}

func (t *paymentTxRepository) GetByID(_ context.Context, id domain.PaymentID) (*domain.Payment, error) {
	p, ok := t.storage[id]
	if !ok {
		return nil, fmt.Errorf("payment not found: %s", id)
	}
	cp := *p
	return &cp, nil
}

// func (r *PaymentsRepository) GetByChargeID(_ context.Context, chargeID string) (*domain.Payment, error) {
// 	r.mu.RLock()
// 	defer r.mu.RUnlock()
//
// 	// Buscar por gateway_charge_id en el storage
// 	for _, p := range r.storage {
// 		if p.GatewayChargeID == chargeID {
// 			cp := *p
// 			return &cp, nil
// 		}
// 	}
//
// 	return nil, fmt.Errorf("payment not found with charge_id: %s", chargeID)
// }

func (r *PaymentsRepository) Update(_ context.Context, p *domain.Payment) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.storage[p.ID]; !ok {
		return errors.New("payment not found")
	}
	p.UpdatedAt = time.Now().UTC()
	cp := *p
	r.storage[p.ID] = &cp
	return nil
}

func (t *paymentTxRepository) Update(_ context.Context, p *domain.Payment) error {
	if _, ok := t.storage[p.ID]; !ok {
		return errors.New("payment not found")
	}
	p.UpdatedAt = time.Now().UTC()
	cp := *p
	t.storage[p.ID] = &cp
	return nil
}

func (t *paymentTxOutboxWriter) CreateOutboxEvent(_ context.Context, event ucpay.OutboxEvent) error {
	cp := event
	t.events[event.EventID] = cp
	return nil
}

func (t *paymentTx) Payments() ucpay.Repository {
	return t.repo
}

func (t *paymentTx) Outbox() ucpay.OutboxWriter {
	return t.outbox
}

func clonePaymentStorage(src map[domain.PaymentID]*domain.Payment) map[domain.PaymentID]*domain.Payment {
	dst := make(map[domain.PaymentID]*domain.Payment, len(src))
	for id, payment := range src {
		cp := *payment
		dst[id] = &cp
	}
	return dst
}

func clonePaymentOutbox(src map[string]ucpay.OutboxEvent) map[string]ucpay.OutboxEvent {
	dst := make(map[string]ucpay.OutboxEvent, len(src))
	for id, event := range src {
		cp := event
		dst[id] = cp
	}
	return dst
}
