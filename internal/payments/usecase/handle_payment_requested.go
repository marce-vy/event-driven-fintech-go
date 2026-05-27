package payments

import (
	"context"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

// WalletCommandPublisher publica comandos hacia el dominio wallet.
// ISP: Separa la responsabilidad de comunicación con wallet.
type WalletCommandPublisher interface {
	PublishWalletDebitRequested(context.Context, WalletDebitRequested) error
}

// HandlePaymentRequested procesa el evento PaymentRequested.
// Transición: PENDING → DEBITING
// Publica: WalletDebitRequested (wallet.commands)
func (s *Payments) HandlePaymentRequested(ctx context.Context, paymentID domain.PaymentID) error {
	payment, err := s.payRepo.GetByID(ctx, paymentID)
	if err != nil {
		return err
	}

	// Idempotencia: solo avanzar si seguía en Pending
	if payment.Status != domain.PaymentStatusPending {
		return nil
	}

	updatedPayment := *payment
	updatedPayment.Status = domain.PaymentStatusDebiting

	if s.txm != nil {
		if err := s.txm.Do(ctx, func(tx Tx) error {
			if err := tx.Payments().Update(ctx, &updatedPayment); err != nil {
				return err
			}

			eventID, err := generateID()
			if err != nil {
				return err
			}

			outboxEvent, err := NewWalletDebitRequestedOutboxEvent(eventID, WalletDebitRequested{
				PaymentID:   string(updatedPayment.ID),
				WalletID:    updatedPayment.WalletID,
				AmountMinor: updatedPayment.AmountMinor,
				Currency:    updatedPayment.Currency,
				Idempotency: string(updatedPayment.ID),
			})
			if err != nil {
				return err
			}

			return tx.Outbox().CreateOutboxEvent(ctx, outboxEvent)
		}); err != nil {
			return err
		}
	} else if err := s.payRepo.Update(ctx, &updatedPayment); err != nil {
		return err
	}

	evt := WalletDebitRequested{
		PaymentID:   string(updatedPayment.ID),
		WalletID:    updatedPayment.WalletID,
		AmountMinor: updatedPayment.AmountMinor,
		Currency:    updatedPayment.Currency,
		Idempotency: string(updatedPayment.ID),
	}

	if err := s.walletCmdPub.PublishWalletDebitRequested(ctx, evt); err != nil {
		return err
	}

	return nil
}
