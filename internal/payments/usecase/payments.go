package payments

import (
	"context"
	"crypto/rand"
	"encoding/hex"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

type Repository interface {
	Create(ctx context.Context, p *domain.Payment) error
	GetByID(ctx context.Context, id domain.PaymentID) (*domain.Payment, error)
	Update(ctx context.Context, p *domain.Payment) error
}

// Tx exposes the payment repository and outbox writer within the same
// application transaction boundary.
type Tx interface {
	Payments() Repository
	Outbox() OutboxWriter
}

// TxManager executes a payment operation inside one transaction boundary.
type TxManager interface {
	Do(ctx context.Context, fn func(tx Tx) error) error
}

type Logger interface {
	Info(msg string, kv ...any)
	Error(msg string, kv ...any)
}

type Metrics interface {
	IncCounter(name string, tags map[string]string, delta float64)
}

// Payments orquesta el flujo de pagos (Saga) reaccionando a eventos.
type Payments struct {
	payRepo         Repository
	txm             TxManager
	paymentCmdPub   PaymentCommandPublisher
	walletCmdPub    WalletCommandPublisher
	gatewayCmdPub   GatewayCommandPublisher
	paymentEventPub PaymentEventPublisher
	log             Logger
	metrics         Metrics
}

func NewPaymentsService(
	payRepo Repository,
	txm TxManager,
	paymentCmdPub PaymentCommandPublisher,
	walletCmdPub WalletCommandPublisher,
	gatewayCmdPub GatewayCommandPublisher,
	paymentEventPub PaymentEventPublisher,
	log Logger,
	metrics Metrics,
) *Payments {
	return &Payments{
		payRepo:         payRepo,
		txm:             txm,
		paymentCmdPub:   paymentCmdPub,
		walletCmdPub:    walletCmdPub,
		gatewayCmdPub:   gatewayCmdPub,
		paymentEventPub: paymentEventPub,
		log:             log,
		metrics:         metrics,
	}
}

// RequestPayment crea el registro en DB (status=PENDING) y publica PaymentRequested.
// Este es el endpoint HTTP síncrono POST /payments.
func (s *Payments) RequestPayment(ctx context.Context, in RequestPaymentInput) (domain.PaymentID, error) {
	newID, err := generateID()
	if err != nil {
		return "", err
	}

	p := newPaymentFromRequest(in, domain.PaymentID(newID))

	if s.txm != nil {
		if err := s.txm.Do(ctx, func(tx Tx) error {
			if err := tx.Payments().Create(ctx, p); err != nil {
				return err
			}

			eventID, err := generateID()
			if err != nil {
				return err
			}

			outboxEvent, err := NewPaymentRequestedOutboxEvent(eventID, PaymentRequested{
				PaymentID:   p.ID,
				UserID:      p.UserID,
				WalletID:    p.WalletID,
				ServiceID:   p.ServiceID,
				AmountMinor: p.AmountMinor,
				Currency:    p.Currency,
				Idempotency: string(p.ID),
			})
			if err != nil {
				return err
			}

			return tx.Outbox().CreateOutboxEvent(ctx, outboxEvent)
		}); err != nil {
			return "", err
		}
	} else if err := s.payRepo.Create(ctx, p); err != nil {
		return "", err
	}

	if err := s.publishPaymentRequested(ctx, p); err != nil {
		return "", err
	}

	return p.ID, nil
}

func newPaymentFromRequest(in RequestPaymentInput, id domain.PaymentID) *domain.Payment {
	return &domain.Payment{
		ID:            id,
		UserID:        in.UserID,
		WalletID:      in.WalletID,
		ServiceID:     in.ServiceID,
		AmountMinor:   in.AmountMinor,
		Currency:      in.Currency,
		Status:        domain.PaymentStatusPending,
		GatewayStatus: domain.GatewayUnknown,
		RetryCount:    0,
	}
}

func (s *Payments) publishPaymentRequested(ctx context.Context, p *domain.Payment) error {
	evt := PaymentRequested{
		PaymentID:   p.ID,
		UserID:      p.UserID,
		WalletID:    p.WalletID,
		ServiceID:   p.ServiceID,
		AmountMinor: p.AmountMinor,
		Currency:    p.Currency,
		Idempotency: string(p.ID),
	}

	return s.paymentCmdPub.PublishPaymentRequested(ctx, evt)
}

// GetPayment obtiene el estado de un pago por su ID.
// Este es el endpoint HTTP síncrono GET /payments/:id.
func (s *Payments) GetPayment(ctx context.Context, paymentID domain.PaymentID) (*domain.Payment, error) {
	return s.payRepo.GetByID(ctx, paymentID)
}

func generateID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
