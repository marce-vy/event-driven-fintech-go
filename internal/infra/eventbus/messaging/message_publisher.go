package messaging

import (
	"context"
	"log"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
)

// RawPublisher es el contrato mínimo del bus actual.
type RawPublisher interface {
	Publish(ctx context.Context, topic string, event []byte) error
}

// Logger is the minimal logger interface needed for publish traces.
type Logger interface {
	Printf(format string, v ...any)
}

// MessagePublisher adapta un bus crudo a un publisher de Message.
type MessagePublisher struct {
	bus    RawPublisher
	logger Logger
}

func NewMessagePublisher(bus RawPublisher) *MessagePublisher {
	return &MessagePublisher{
		bus:    bus,
		logger: log.Default(),
	}
}

func NewMessagePublisherWithLogger(bus RawPublisher, logger Logger) *MessagePublisher {
	if logger == nil {
		logger = log.Default()
	}
	return &MessagePublisher{
		bus:    bus,
		logger: logger,
	}
}

func (p *MessagePublisher) Publish(ctx context.Context, msg message.Message) error {
	start := time.Now()

	// Por ahora ignoramos headers/key en el bus in-memory.
	ctxWithHeaders := message.WithHeaders(ctx, msg.Headers)
	err := p.bus.Publish(ctxWithHeaders, msg.Topic, msg.Value)
	if err != nil {
		p.logger.Printf("event=message_publish topic=%q key=%q type=%q version=%q message_id=%q correlation_id=%q status=%q duration_ms=%d error=%q",
			msg.Topic,
			msg.Key,
			msg.Headers["type"],
			msg.Headers["version"],
			msg.Headers["message_id"],
			msg.Headers["correlation_id"],
			"fail",
			time.Since(start).Milliseconds(),
			err.Error(),
		)
		return err
	}

	p.logger.Printf("event=message_publish topic=%q key=%q type=%q version=%q message_id=%q correlation_id=%q status=%q duration_ms=%d",
		msg.Topic,
		msg.Key,
		msg.Headers["type"],
		msg.Headers["version"],
		msg.Headers["message_id"],
		msg.Headers["correlation_id"],
		"success",
		time.Since(start).Milliseconds(),
	)
	return nil
}
