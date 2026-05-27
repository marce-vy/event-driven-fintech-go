package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"log"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
)

// Handler procesa un mensaje deserializado desde el bus.
type Handler func(ctx context.Context, payload []byte) error

// Dispatcher enruta mensajes por Type manteniendo una sola suscripción al topic.
type Dispatcher struct {
	handlers map[string]Handler
}

func NewDispatcher() *Dispatcher {
	return &Dispatcher{
		handlers: make(map[string]Handler),
	}
}

// RegisterHandler asocia un tipo de mensaje con su handler.
func (d *Dispatcher) RegisterHandler(messageType string, handler Handler) {
	d.handlers[messageType] = handler
}

// Dispatch parsea el envelope y enruta al handler correspondiente.
func (d *Dispatcher) Dispatch(ctx context.Context, payload []byte) error {
	var env envelope
	if err := json.Unmarshal(payload, &env); err != nil {
		log.Printf("invalid payments envelope: %v", err)
		return errtax.Poison(err)
	}
	if env.Type == "" {
		log.Printf("payments envelope missing type")
		return errtax.Poison(errors.New("payments envelope missing type"))
	}

	handler, ok := d.handlers[env.Type]
	if !ok {
		log.Printf("payments.commands unknown message type: %s", env.Type)
		return errtax.Poison(errors.New("payments.commands unknown message type"))
	}

	return handler(ctx, payload)
}
