package payments

import (
	"context"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

// PaymentEventPublisher publica eventos de dominio de payments (outcomes finales).
// ISP: Agrupa eventos de resultado final del pago.
type PaymentEventPublisher interface {
	PublishPaymentFailed(context.Context, PaymentFailed) error
	PublishPaymentCompleted(context.Context, PaymentCompleted) error
}

// HandleGatewayChargeSucceeded procesa el evento GatewayChargeSucceeded (éxito del cargo).
// Transición: CHARGING → SUCCEEDED
// Publica: PaymentCompleted (payments.events)
// Este es el paso final del happy path: el PSP aprobó el cargo.
func (s *Payments) HandleGatewayChargeSucceeded(ctx context.Context, paymentID domain.PaymentID, chargeID string) error {
	payment, err := s.payRepo.GetByID(ctx, paymentID)
	if err != nil {
		return err
	}

	// Idempotencia: si ya está en SUCCEEDED, no reprocesar
	if payment.Status == domain.PaymentStatusSucceeded {
		logPaymentAlreadySucceeded(s.log, paymentID, payment.GatewayChargeID)
		return nil
	}

	// Validar que el pago esté en un estado coherente (CHARGING)
	if payment.Status != domain.PaymentStatusCharging {
		logUnexpectedStatusForSuccess(s.log, paymentID, payment.Status)

		// En producción, podríamos enviar a DLQ, pero por ahora solo logueamos
		return nil
	}

	updatedPayment := *payment
	updatedPayment.Status = domain.PaymentStatusSucceeded
	updatedPayment.GatewayStatus = domain.GatewaySucceeded
	updatedPayment.GatewayChargeID = chargeID

	if s.txm != nil {
		if err := s.txm.Do(ctx, func(tx Tx) error {
			if err := tx.Payments().Update(ctx, &updatedPayment); err != nil {
				return err
			}

			eventID, err := generateID()
			if err != nil {
				return err
			}

			outboxEvent, err := NewPaymentCompletedOutboxEvent(eventID, PaymentCompleted{
				PaymentID: string(updatedPayment.ID),
				Amount:    updatedPayment.AmountMinor,
				Currency:  updatedPayment.Currency,
				ChargeID:  chargeID,
			})
			if err != nil {
				return err
			}

			return tx.Outbox().CreateOutboxEvent(ctx, outboxEvent)
		}); err != nil {
			return err
		}
	} else {
		// Actualizar el pago a SUCCEEDED
		if err := s.updatePaymentAsSucceeded(ctx, &updatedPayment, chargeID); err != nil {
			return err
		}
	}

	if err := s.publishPaymentCompleted(ctx, &updatedPayment, chargeID); err != nil {
		return err
	}

	s.metrics.IncCounter("payments.completed", nil, 1)
	s.log.Info("payment completed successfully",
		"payment_id", paymentID,
		"charge_id", chargeID,
	)

	return nil
}

func logPaymentAlreadySucceeded(log Logger, paymentID domain.PaymentID, chargeID string) {
	log.Info("payment already succeeded, skipping",
		"payment_id", paymentID,
		"gateway_charge_id", chargeID,
	)
}

func logUnexpectedStatusForSuccess(log Logger, paymentID domain.PaymentID, status domain.PaymentStatus) {
	log.Error("unexpected payment status for charge success",
		"payment_id", paymentID,
		"status", status,
	)
}

func (s *Payments) publishPaymentCompleted(ctx context.Context, payment *domain.Payment, chargeID string) error {
	return s.paymentEventPub.PublishPaymentCompleted(ctx, PaymentCompleted{
		PaymentID: string(payment.ID),
		Amount:    payment.AmountMinor,
		Currency:  payment.Currency,
		ChargeID:  chargeID,
	})
}

func (s *Payments) updatePaymentAsSucceeded(ctx context.Context, payment *domain.Payment, chargeID string) error {
	payment.Status = domain.PaymentStatusSucceeded
	payment.GatewayStatus = domain.GatewaySucceeded
	payment.GatewayChargeID = chargeID

	return s.payRepo.Update(ctx, payment)
}

// HandleGatewayChargeFailed procesa el evento GatewayChargeFailed (fallo del cargo).
// Transición: CHARGING → FAILED
// Publica: PaymentFailed (payments.events)
func (s *Payments) HandleGatewayChargeFailed(ctx context.Context, paymentID domain.PaymentID, reason string) error {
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

	// Validar que el pago esté en un estado coherente (CHARGING)
	if payment.Status != domain.PaymentStatusCharging {
		s.log.Error("unexpected payment status for gateway charge failure",
			"payment_id", paymentID,
			"status", payment.Status,
		)
		return nil
	}

	updatedPayment := *payment
	updatedPayment.Status = domain.PaymentStatusFailed
	updatedPayment.GatewayStatus = domain.GatewayFailed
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

	if err := s.paymentEventPub.PublishPaymentFailed(ctx, PaymentFailed{
		PaymentID: string(updatedPayment.ID),
		Reason:    reason,
	}); err != nil {
		return err
	}

	s.metrics.IncCounter("payments.failed", map[string]string{"reason": "gateway_failure"}, 1)
	s.log.Info("payment failed due to gateway charge failure",
		"payment_id", paymentID,
		"reason", reason,
	)

	return nil
}
