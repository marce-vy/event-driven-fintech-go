package messaging

import (
	"context"
	"crypto/rand"
	"encoding/hex"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
	wallet "github.com/marce-vy/event-driven-fintech-go/internal/wallet/usecase"
)

// EventBus define el contrato mínimo para publicar y suscribir mensajes.
type EventBus interface {
	Publish(ctx context.Context, msg message.Message) error
}

const defaultProducerName = "wallet-service"

// WalletEventPublisher implementa wallet.EventPublisher.
type WalletEventPublisher struct {
	bus   EventBus
	topic string
}

func NewWalletEventPublisher(bus EventBus, topic string) *WalletEventPublisher {
	return &WalletEventPublisher{
		bus:   bus,
		topic: topic,
	}
}

func (p *WalletEventPublisher) PublishWalletDebited(ctx context.Context, evt wallet.WalletDebited) error {
	messageID, err := newMessageID()
	if err != nil {
		return err
	}
	correlationID := contextHeaderOrDefault(ctx, "correlation_id", messageID)
	causationID := contextHeaderOrDefault(ctx, "message_id", messageID)

	payload := WalletDebitedV1{
		Type:      TypeWalletDebited,
		Version:   "v1",
		MessageID: messageID,
		PaymentID: evt.PaymentID,
		WalletID:  string(evt.WalletID),
		Amount:    evt.AmountMinor,
		Currency:  evt.Currency,
	}

	msg, err := message.New(
		p.topic,
		evt.PaymentID,
		payload,
		message.WithType(TypeWalletDebited),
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

func (p *WalletEventPublisher) PublishWalletDebitRejected(ctx context.Context, evt wallet.WalletDebitRejected) error {
	reason := evt.Reason
	if reason == "" {
		reason = "UNKNOWN"
	}

	messageID, err := newMessageID()
	if err != nil {
		return err
	}
	correlationID := contextHeaderOrDefault(ctx, "correlation_id", messageID)
	causationID := contextHeaderOrDefault(ctx, "message_id", messageID)

	payload := WalletDebitRejectedV1{
		Type:      TypeWalletDebitRejected,
		Version:   "v1",
		MessageID: messageID,
		PaymentID: evt.PaymentID,
		WalletID:  string(evt.WalletID),
		Amount:    evt.AmountMinor,
		Currency:  evt.Currency,
		Reason:    reason,
	}

	msg, err := message.New(
		p.topic,
		evt.PaymentID,
		payload,
		message.WithType(TypeWalletDebitRejected),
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
