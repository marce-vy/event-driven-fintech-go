package messaging

import (
	"context"
	"crypto/rand"
	"encoding/hex"

	gateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
)

// EventBus define el contrato mínimo para publicar y suscribir mensajes.
type EventBus interface {
	Publish(ctx context.Context, msg message.Message) error
}

const defaultProducerName = "gateway-service"

// GatewayEventPublisher implementa gateway.EventPublisher.
type GatewayEventPublisher struct {
	bus   EventBus
	topic string
}

func NewGatewayEventPublisher(bus EventBus, topic string) *GatewayEventPublisher {
	return &GatewayEventPublisher{
		bus:   bus,
		topic: topic,
	}
}

func (p *GatewayEventPublisher) PublishChargeSucceeded(ctx context.Context, evt gateway.ChargeSucceeded) error {
	messageID, err := newMessageID()
	if err != nil {
		return err
	}
	correlationID := contextHeaderOrDefault(ctx, "correlation_id", messageID)
	causationID := contextHeaderOrDefault(ctx, "message_id", messageID)

	payloadStruct := GatewayChargeSucceededV1{
		Type:      TypeGatewayChargeSucceeded,
		Version:   "v1",
		MessageID: messageID,
		PaymentID: evt.PaymentID,
		ChargeID:  evt.ChargeID,
	}

	msg, err := message.New(
		p.topic,
		evt.PaymentID,
		payloadStruct,
		message.WithType(TypeGatewayChargeSucceeded),
		message.WithVersion("v1"),
		message.WithCorrelationID(correlationID),
		message.WithMessageID(messageID),
		message.WithCausationID(causationID),
		message.WithAggregateID(evt.PaymentID),
		message.WithProducer(defaultProducerName),
	)
	if err != nil {
		return err
	}

	return p.bus.Publish(ctx, msg)
}

func (p *GatewayEventPublisher) PublishChargeFailed(ctx context.Context, evt gateway.ChargeFailed) error {
	messageID, err := newMessageID()
	if err != nil {
		return err
	}
	correlationID := contextHeaderOrDefault(ctx, "correlation_id", messageID)
	causationID := contextHeaderOrDefault(ctx, "message_id", messageID)

	payloadStruct := GatewayChargeFailedV1{
		Type:      TypeGatewayChargeFailed,
		Version:   "v1",
		MessageID: messageID,
		PaymentID: evt.PaymentID,
		Reason:    evt.Reason,
	}

	msg, err := message.New(
		p.topic,
		evt.PaymentID,
		payloadStruct,
		message.WithType(TypeGatewayChargeFailed),
		message.WithVersion("v1"),
		message.WithCorrelationID(correlationID),
		message.WithMessageID(messageID),
		message.WithCausationID(causationID),
		message.WithAggregateID(evt.PaymentID),
		message.WithProducer(defaultProducerName),
	)
	if err != nil {
		return err
	}

	return p.bus.Publish(ctx, msg)
}

func newMessageID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

func contextHeaderOrDefault(ctx context.Context, key, fallback string) string {
	if v := message.Header(ctx, key); v != "" {
		return v
	}
	return fallback
}
