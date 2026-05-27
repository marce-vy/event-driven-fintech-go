package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	ucgateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
	payments "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
)

// GatewayCommandService expone el manejo de comandos hacia el PSP.
type GatewayCommandService interface {
	HandleChargeRequested(context.Context, ucgateway.ChargeRequested) error
}

// PaymentGatewayEventHandler expone cómo reaccionar a eventos del Gateway.
type PaymentGatewayEventHandler interface {
	HandleGatewayChargeSucceeded(context.Context, domain.PaymentID, string) error
	HandleGatewayChargeFailed(context.Context, domain.PaymentID, string) error
}

// ProcessedStore manages consumer message idempotency.
type ProcessedStore interface {
	MarkIfNew(ctx context.Context, consumerGroup, messageID string, ttl time.Duration) (bool, error)
}

const (
	// ConsumerGroupGatewayCommands is the consumer group name for gateway commands
	ConsumerGroupGatewayCommands = "gateway-cg"
	// ConsumerGroupGatewayEvents is the consumer group for gateway events
	ConsumerGroupGatewayEvents = "gateway-cg-events"
	// MessageTTL is how long a processed message ID is kept for deduplication
	MessageTTL = 24 * time.Hour
)

// Compile-time checks
var (
	_ GatewayCommandService      = (*ucgateway.Gateway)(nil)
	_ PaymentGatewayEventHandler = (*payments.Payments)(nil)
)

// RegisterCommands devuelve el handler crudo para el topic gateway.commands.
func RegisterCommands(gatewaySvc GatewayCommandService, store ProcessedStore) (string, func(context.Context, []byte) error) {
	return "gateway.commands", newGatewayCommandHandler(gatewaySvc, store)
}

// RegisterEvents devuelve el handler crudo para el topic gateway.events.
func RegisterEvents(paymentSvc PaymentGatewayEventHandler, store ProcessedStore) (string, func(context.Context, []byte) error) {
	return "gateway.events", newGatewayEventsHandler(paymentSvc, store)
}

func newGatewayCommandHandler(gatewaySvc GatewayCommandService, store ProcessedStore) func(context.Context, []byte) error {
	return func(ctx context.Context, payload []byte) error {
		var msg GatewayChargeRequestedV1
		if err := json.Unmarshal(payload, &msg); err != nil {
			log.Printf("invalid GatewayChargeRequested payload: %v", err)
			return errtax.Poison(err)
		}

		if msg.Type != TypeGatewayChargeRequested {
			return errtax.Poison(errors.New("unexpected GatewayChargeRequested type"))
		}

		if msg.Version != "" && msg.Version != "v1" {
			log.Printf("unsupported GatewayChargeRequested version: %s", msg.Version)
			return errtax.Poison(errors.New("unsupported GatewayChargeRequested version"))
		}

		messageID := message.Header(ctx, "message_id")
		// Check idempotency: only process if this message is new
		if store != nil && messageID != "" {
			isNew, err := store.MarkIfNew(ctx, ConsumerGroupGatewayCommands, messageID, MessageTTL)
			if err != nil {
				log.Printf("idempotency check failed: %v", err)
				return errtax.Retryable(err)
			}

			if !isNew {
				log.Printf("GatewayChargeRequested duplicate: message_id=%s, payment_id=%s", messageID, msg.PaymentID)
				_ = message.SetHeader(ctx, "consume_status", "ignored")
				return nil // ACK duplicate
			}
		}

		evt := ucgateway.ChargeRequested{
			PaymentID: msg.PaymentID,
			Amount:    msg.Amount,
			Currency:  msg.Currency,
		}

		if err := gatewaySvc.HandleChargeRequested(ctx, evt); err != nil {
			log.Printf("handle GatewayChargeRequested failed: %v", err)
			return err
		}

		return nil // process OK, ready to commit
	}
}

func newGatewayEventsHandler(paymentSvc PaymentGatewayEventHandler, store ProcessedStore) func(context.Context, []byte) error {
	return func(ctx context.Context, payload []byte) error {
		var msg GatewayEventV1
		if err := json.Unmarshal(payload, &msg); err != nil {
			log.Printf("invalid gateway event payload: %v", err)
			return errtax.Poison(err)
		}
		if msg.Version != "" && msg.Version != "v1" {
			log.Printf("unsupported gateway event version: %s", msg.Version)
			return errtax.Poison(errors.New("unsupported gateway event version"))
		}

		messageID := message.Header(ctx, "message_id")
		// Check idempotency: only process if this message is new
		if store != nil && messageID != "" {
			isNew, err := store.MarkIfNew(ctx, ConsumerGroupGatewayEvents, messageID, MessageTTL)
			if err != nil {
				log.Printf("idempotency check failed: %v", err)
				return errtax.Retryable(err)
			}
			if !isNew {
				log.Printf("gateway event duplicate: message_id=%s, type=%s", messageID, msg.Type)
				_ = message.SetHeader(ctx, "consume_status", "ignored")
				return nil // ACK duplicate
			}
		}

		switch msg.Type {
		case TypeGatewayChargeSucceeded:
			if msg.PaymentID == "" {
				log.Printf("GatewayChargeSucceeded missing payment_id")
				return errtax.Poison(errors.New("GatewayChargeSucceeded missing payment_id"))
			}
			if err := paymentSvc.HandleGatewayChargeSucceeded(ctx, domain.PaymentID(msg.PaymentID), msg.ChargeID); err != nil {
				log.Printf("handle GatewayChargeSucceeded failed: %v", err)
				return err
			}
		case TypeGatewayChargeFailed:
			if msg.PaymentID == "" {
				log.Printf("GatewayChargeFailed missing payment_id")
				return errtax.Poison(errors.New("GatewayChargeFailed missing payment_id"))
			}
			if err := paymentSvc.HandleGatewayChargeFailed(ctx, domain.PaymentID(msg.PaymentID), msg.Reason); err != nil {
				log.Printf("handle GatewayChargeFailed failed: %v", err)
				return err
			}
		default:
			// ignorar otros eventos
			_ = message.SetHeader(ctx, "consume_status", "ignored")
		}
		return nil // process OK, ready to commit
	}
}
