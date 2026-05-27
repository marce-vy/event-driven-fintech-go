package messaging

import (
	"context"
	"crypto/rand"
	"encoding/hex"

	gatewaycontracts "github.com/marce-vy/event-driven-fintech-go/internal/gateway/messaging"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
	payments "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
	walletcontracts "github.com/marce-vy/event-driven-fintech-go/internal/wallet/messaging"
)

type EventBus interface {
	Publish(ctx context.Context, msg message.Message) error
}

const defaultProducerName = "payments-service"

// PaymentCommandPublisher implementa payments.PaymentCommandPublisher.
type PaymentCommandPublisher struct {
	bus   EventBus
	topic string
}

func NewPaymentCommandPublisher(bus EventBus) *PaymentCommandPublisher {
	return NewPaymentCommandPublisherWithTopic(bus, TopicPaymentsCommands)
}

func NewPaymentCommandPublisherWithTopic(bus EventBus, topic string) *PaymentCommandPublisher {
	if topic == "" {
		topic = TopicPaymentsCommands
	}
	return &PaymentCommandPublisher{
		bus:   bus,
		topic: topic,
	}
}

func (p *PaymentCommandPublisher) PublishPaymentRequested(ctx context.Context, evt payments.PaymentRequested) error {
	messageID, err := newMessageID()
	if err != nil {
		return err
	}
	correlationID := contextHeaderOrDefault(ctx, "correlation_id", messageID)
	causationID := contextHeaderOrDefault(ctx, "message_id", messageID)

	dto := PaymentRequestedV1{
		Type:        TypePaymentRequested,
		Version:     "v1",
		MessageID:   messageID,
		PaymentID:   string(evt.PaymentID),
		UserID:      evt.UserID,
		WalletID:    evt.WalletID,
		ServiceID:   evt.ServiceID,
		Amount:      evt.AmountMinor,
		Currency:    evt.Currency,
		Idempotency: evt.Idempotency,
	}

	msg, err := message.New(p.topic, string(evt.PaymentID), &dto,
		message.WithType(TypePaymentRequested),
		message.WithVersion("v1"),
		message.WithCorrelationID(correlationID),
		message.WithMessageID(messageID),
		message.WithCausationID(causationID),
		message.WithAggregateID(string(evt.PaymentID)),
		message.WithProducer(defaultProducerName),
	)
	if err != nil {
		return err
	}
	return p.bus.Publish(ctx, msg)
}

// WalletCommandPublisher implementa payments.WalletCommandPublisher.
type WalletCommandPublisher struct {
	bus   EventBus
	topic string
}

func NewWalletCommandPublisher(bus EventBus) *WalletCommandPublisher {
	return NewWalletCommandPublisherWithTopic(bus, "wallet.commands")
}

func NewWalletCommandPublisherWithTopic(bus EventBus, topic string) *WalletCommandPublisher {
	if topic == "" {
		topic = "wallet.commands"
	}
	return &WalletCommandPublisher{
		bus:   bus,
		topic: topic,
	}
}

func (p *WalletCommandPublisher) PublishWalletDebitRequested(ctx context.Context, evt payments.WalletDebitRequested) error {
	messageID, err := newMessageID()
	if err != nil {
		return err
	}
	correlationID := contextHeaderOrDefault(ctx, "correlation_id", messageID)
	causationID := contextHeaderOrDefault(ctx, "message_id", messageID)

	payloadStruct := walletcontracts.WalletDebitRequestedV1{
		Type:           walletcontracts.TypeWalletDebitRequested,
		PaymentID:      evt.PaymentID,
		WalletID:       evt.WalletID,
		Amount:         evt.AmountMinor,
		Currency:       evt.Currency,
		IdempotencyKey: evt.Idempotency,
		Version:        "v1",
		MessageID:      messageID,
	}

	msg, err := message.New(p.topic, evt.PaymentID, &payloadStruct,
		message.WithType(walletcontracts.TypeWalletDebitRequested),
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

// GatewayCommandPublisher implementa payments.GatewayCommandPublisher.
type GatewayCommandPublisher struct {
	bus   EventBus
	topic string
}

func NewGatewayCommandPublisher(bus EventBus) *GatewayCommandPublisher {
	return NewGatewayCommandPublisherWithTopic(bus, "gateway.commands")
}

func NewGatewayCommandPublisherWithTopic(bus EventBus, topic string) *GatewayCommandPublisher {
	if topic == "" {
		topic = "gateway.commands"
	}
	return &GatewayCommandPublisher{
		bus:   bus,
		topic: topic,
	}
}

func (p *GatewayCommandPublisher) PublishGatewayChargeRequested(ctx context.Context, evt payments.GatewayChargeRequested) error {
	messageID, err := newMessageID()
	if err != nil {
		return err
	}
	correlationID := contextHeaderOrDefault(ctx, "correlation_id", messageID)
	causationID := contextHeaderOrDefault(ctx, "message_id", messageID)

	payloadStruct := gatewaycontracts.GatewayChargeRequestedV1{
		Type:      gatewaycontracts.TypeGatewayChargeRequested,
		PaymentID: evt.PaymentID,
		Amount:    evt.Amount,
		Currency:  evt.Currency,
		Version:   "v1",
		MessageID: messageID,
	}

	msg, err := message.New(p.topic, evt.PaymentID, &payloadStruct,
		message.WithType(gatewaycontracts.TypeGatewayChargeRequested),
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

// PaymentEventPublisher implementa payments.PaymentEventPublisher.
type PaymentEventPublisher struct {
	bus   EventBus
	topic string
}

func NewPaymentEventPublisher(bus EventBus) *PaymentEventPublisher {
	return NewPaymentEventPublisherWithTopic(bus, "payments.events")
}

func NewPaymentEventPublisherWithTopic(bus EventBus, topic string) *PaymentEventPublisher {
	if topic == "" {
		topic = "payments.events"
	}
	return &PaymentEventPublisher{
		bus:   bus,
		topic: topic,
	}
}

func (p *PaymentEventPublisher) PublishPaymentFailed(ctx context.Context, evt payments.PaymentFailed) error {
	messageID, err := newMessageID()
	if err != nil {
		return err
	}
	correlationID := contextHeaderOrDefault(ctx, "correlation_id", messageID)
	causationID := contextHeaderOrDefault(ctx, "message_id", messageID)

	payloadStruct := PaymentFailedV1{
		Type:      TypePaymentFailed,
		PaymentID: evt.PaymentID,
		Reason:    evt.Reason,
		Version:   "v1",
		MessageID: messageID,
	}

	msg, err := message.New(p.topic, evt.PaymentID, payloadStruct,
		message.WithType(TypePaymentFailed),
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

func (p *PaymentEventPublisher) PublishPaymentCompleted(ctx context.Context, evt payments.PaymentCompleted) error {
	messageID, err := newMessageID()
	if err != nil {
		return err
	}
	correlationID := contextHeaderOrDefault(ctx, "correlation_id", messageID)
	causationID := contextHeaderOrDefault(ctx, "message_id", messageID)

	payloadStruct := PaymentCompletedV1{
		Type:      TypePaymentCompleted,
		PaymentID: evt.PaymentID,
		Amount:    evt.Amount,
		Currency:  evt.Currency,
		ChargeID:  evt.ChargeID,
		Version:   "v1",
		MessageID: messageID,
	}

	msg, err := message.New(p.topic, evt.PaymentID, payloadStruct,
		message.WithType(TypePaymentCompleted),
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
