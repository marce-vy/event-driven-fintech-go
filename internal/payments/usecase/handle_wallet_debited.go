package payments

import (
	"context"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

// GatewayCommandPublisher publica comandos hacia el gateway/PSP.
// ISP: Separa la responsabilidad de comunicación con gateway.
type GatewayCommandPublisher interface {
	PublishGatewayChargeRequested(context.Context, GatewayChargeRequested) error
}

// HandleWalletDebited procesa el evento WalletDebited (éxito del débito).
// Transición: DEBITING → CHARGING
// Publica: GatewayChargeRequested (gateway.commands)
func (s *Payments) HandleWalletDebited(ctx context.Context, paymentID domain.PaymentID) error {
	payment, err := s.payRepo.GetByID(ctx, paymentID)
	if err != nil {
		return err
	}

	// Idempotencia: solo avanzar si seguía en Debiting
	if payment.Status != domain.PaymentStatusDebiting {
		return nil
	}

	updatedPayment := *payment
	updatedPayment.Status = domain.PaymentStatusCharging
	updatedPayment.GatewayStatus = domain.GatewayPending

	if s.txm != nil {
		if err := s.txm.Do(ctx, func(tx Tx) error {
			if err := tx.Payments().Update(ctx, &updatedPayment); err != nil {
				return err
			}

			eventID, err := generateID()
			if err != nil {
				return err
			}

			outboxEvent, err := NewGatewayChargeRequestedOutboxEvent(eventID, GatewayChargeRequested{
				PaymentID: string(updatedPayment.ID),
				Amount:    updatedPayment.AmountMinor,
				Currency:  updatedPayment.Currency,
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

	evt := GatewayChargeRequested{
		PaymentID: string(updatedPayment.ID),
		Amount:    updatedPayment.AmountMinor,
		Currency:  updatedPayment.Currency,
	}

	if err := s.gatewayCmdPub.PublishGatewayChargeRequested(ctx, evt); err != nil {
		return err
	}

	return nil
}

// HandleWalletDebitRejected procesa el evento WalletDebitRejected (rechazo del débito).
// Transición: DEBITING → FAILED
// Publica: PaymentFailed (payments.events)
func (s *Payments) HandleWalletDebitRejected(ctx context.Context, paymentID domain.PaymentID, reason string) error {
	payment, err := s.payRepo.GetByID(ctx, paymentID)
	if err != nil {
		return err
	}

	// Idempotencia: si ya está en FAILED, no reprocesar
	if payment.Status == domain.PaymentStatusFailed {
		s.log.Info("payment already failed, skipping",
			"payment_id", paymentID,
			"failure_reason", payment.FailureReason,
		)
		return nil
	}

	// Validar que el pago esté en un estado coherente (DEBITING)
	if payment.Status != domain.PaymentStatusDebiting {
		s.log.Error("unexpected payment status for wallet debit rejection",
			"payment_id", paymentID,
			"status", payment.Status,
		)
		// En producción, podríamos enviar a DLQ, pero por ahora solo logueamos
		return nil
	}

	// Actualizar el pago a FAILED
	updatedPayment := *payment
	updatedPayment.Status = domain.PaymentStatusFailed
	updatedPayment.FailureReason = reason

	if s.txm != nil {
		if err := s.txm.Do(ctx, func(tx Tx) error {
			if err := tx.Payments().Update(ctx, &updatedPayment); err != nil {
				return err
			}

			eventID, err := generateID()
			if err != nil {
				return err
			}

			outboxEvent, err := NewPaymentFailedOutboxEvent(eventID, PaymentFailed{
				PaymentID: string(updatedPayment.ID),
				Reason:    reason,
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

	// Publicar PaymentFailed (evento de dominio)
	evt := PaymentFailed{
		PaymentID: string(updatedPayment.ID),
		Reason:    reason,
	}

	if err := s.paymentEventPub.PublishPaymentFailed(ctx, evt); err != nil {
		return err
	}

	s.metrics.IncCounter("payments.failed", map[string]string{"reason": reason}, 1)
	s.log.Info("payment failed due to wallet debit rejection",
		"payment_id", paymentID,
		"reason", reason,
	)

	return nil
}
