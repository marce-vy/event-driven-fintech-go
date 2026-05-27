package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
	payments "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
)

// PaymentService expone solo los métodos que necesita el consumer de mensajes.
type PaymentService interface {
	HandlePaymentRequested(context.Context, domain.PaymentID) error
	HandleWalletDebited(context.Context, domain.PaymentID) error
	HandleWalletDebitRejected(context.Context, domain.PaymentID, string) error
}

// ProcessedStore manages consumer message idempotency.
type ProcessedStore interface {
	MarkIfNew(ctx context.Context, consumerGroup, messageID string, ttl time.Duration) (bool, error)
}

// Compile-time check
var _ PaymentService = (*payments.Payments)(nil)

const (
	// ConsumerGroupPayments is the consumer group name for payments BC
	ConsumerGroupPayments = "payments-cg"
	// ConsumerGroupWalletEvents is the consumer group for wallet events
	ConsumerGroupWalletEvents = "payments-cg-wallet"
	// MessageTTL is how long a processed message ID is kept for deduplication
	MessageTTL = 24 * time.Hour
)

// Register devuelve el handler crudo para el topic payments.commands.
func Register(paymentSvc PaymentService, store ProcessedStore) (string, Handler) {
	dispatcher := NewDispatcher()
	dispatcher.RegisterHandler(TypePaymentRequested, newPaymentRequestedHandler(paymentSvc, store))
	return TopicPaymentsCommands, dispatcher.Dispatch
}

// RegisterWalletEvents devuelve el handler crudo para el topic wallet.events.
func RegisterWalletEvents(paymentSvc PaymentService, store ProcessedStore) (string, func(context.Context, []byte) error) {
	return TopicWalletEvents, newWalletEventsHandler(paymentSvc, store)
}

func newPaymentRequestedHandler(paymentSvc PaymentService, store ProcessedStore) Handler {
	return func(ctx context.Context, payload []byte) error {
		var msg PaymentRequestedV1
		if err := json.Unmarshal(payload, &msg); err != nil {
			log.Printf("invalid PaymentRequested payload: %v", err)
			return errtax.Poison(err)
		}
		if msg.Type != TypePaymentRequested {
			return errtax.Poison(errors.New("unexpected PaymentRequested type"))
		}
		if msg.Version != "" && msg.Version != "v1" {
			log.Printf("unsupported PaymentRequested version: %s", msg.Version)
			return errtax.Poison(errors.New("unsupported PaymentRequested version"))
		}
		if msg.PaymentID == "" {
			log.Printf("PaymentRequested missing payment_id")
			return errtax.Poison(errors.New("PaymentRequested missing payment_id"))
		}

		messageID := message.Header(ctx, "message_id")
		// Check idempotency: only process if this message is new
		if store != nil && messageID != "" {
			isNew, err := store.MarkIfNew(ctx, ConsumerGroupPayments, messageID, MessageTTL)
			if err != nil {
				log.Printf("idempotency check failed: %v", err)
				return errtax.Retryable(err)
			}
			if !isNew {
				log.Printf("PaymentRequested duplicate: message_id=%s, payment_id=%s", messageID, msg.PaymentID)
				_ = message.SetHeader(ctx, "consume_status", "ignored")
				return nil // ACK duplicate
			}
		}

		if err := paymentSvc.HandlePaymentRequested(ctx, domain.PaymentID(msg.PaymentID)); err != nil {
			log.Printf("handle PaymentRequested failed: %v", err)
			return err
		}
		return nil // process OK, ready to commit
	}
}

func newWalletEventsHandler(paymentSvc PaymentService, store ProcessedStore) func(context.Context, []byte) error {
	return func(ctx context.Context, payload []byte) error {
		var msg WalletEventMessage
		if err := json.Unmarshal(payload, &msg); err != nil {
			log.Printf("invalid wallet event payload: %v", err)
			return errtax.Poison(err)
		}

		messageID := message.Header(ctx, "message_id")
		// Check idempotency: only process if this message is new
		if store != nil && messageID != "" {
			isNew, err := store.MarkIfNew(ctx, ConsumerGroupWalletEvents, messageID, MessageTTL)
			if err != nil {
				log.Printf("idempotency check failed: %v", err)
				return errtax.Retryable(err)
			}
			if !isNew {
				log.Printf("wallet event duplicate: message_id=%s, type=%s", messageID, msg.Type)
				_ = message.SetHeader(ctx, "consume_status", "ignored")
				return nil // ACK duplicate
			}
		}

		switch msg.Type {
		case "WalletDebited":
			if msg.PaymentID == "" {
				log.Printf("WalletDebited missing payment_id")
				return errtax.Poison(errors.New("WalletDebited missing payment_id"))
			}
			if err := paymentSvc.HandleWalletDebited(ctx, domain.PaymentID(msg.PaymentID)); err != nil {
				log.Printf("handle WalletDebited failed: %v", err)
				return err
			}
		case "WalletDebitRejected":
			if msg.PaymentID == "" {
				log.Printf("WalletDebitRejected missing payment_id")
				return errtax.Poison(errors.New("WalletDebitRejected missing payment_id"))
			}
			if err := paymentSvc.HandleWalletDebitRejected(ctx, domain.PaymentID(msg.PaymentID), msg.Reason); err != nil {
				log.Printf("handle WalletDebitRejected failed: %v", err)
				return err
			}
		default:
			// ignorar otros eventos
			_ = message.SetHeader(ctx, "consume_status", "ignored")
		}
		return nil // process OK, ready to commit
	}
}
