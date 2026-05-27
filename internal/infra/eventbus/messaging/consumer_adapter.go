package messaging

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/wrapper"
)

// EventBus is the minimal interface needed to subscribe/unsubscribe handlers.
type EventBus interface {
	Subscribe(ctx context.Context, topic string, handler func(context.Context, []byte) error) (subscriptionID string, err error)
	Unsubscribe(ctx context.Context, topic, subscriptionID string) error
}

// HandlerSpec defines a raw handler and its topic.
type HandlerSpec struct {
	Name          string
	Topic         string
	ConsumerGroup string
	Handler       func(context.Context, []byte) error
}

// ConsumerAdapter coordinates handler lifecycle and shutdown.
// It owns the WaitGroup and wraps handlers internally.
type ConsumerAdapter struct {
	bus      EventBus
	handlers []HandlerSpec
	timeout  time.Duration
	logger   wrapper.Logger
	closeFn  func() error

	wg   sync.WaitGroup
	subs []subscription
	ctx  context.Context
	stop atomic.Bool
}

type subscription struct {
	topic string
	id    string
}

// NewConsumerAdapter builds an adapter with handler specs and shutdown coordination.
func NewConsumerAdapter(bus EventBus, handlers []HandlerSpec, timeout time.Duration, logger wrapper.Logger, closeFn func() error) *ConsumerAdapter {
	return &ConsumerAdapter{
		bus:      bus,
		handlers: handlers,
		timeout:  timeout,
		logger:   logger,
		closeFn:  closeFn,
	}
}

// Run subscribes all handlers and keeps the adapter ready.
func (a *ConsumerAdapter) Run(ctx context.Context) error {
	a.ctx = ctx
	for _, spec := range a.handlers {
		wrapped := a.wrap(spec.Name, spec.Topic, spec.Handler)
		id, err := a.bus.Subscribe(ctx, spec.Topic, wrapped)
		if err != nil {
			return err
		}
		a.subs = append(a.subs, subscription{topic: spec.Topic, id: id})
	}
	return nil
}

// Shutdown stops new handler executions, waits in-flight work, and closes.
func (a *ConsumerAdapter) Shutdown(ctx context.Context) error {
	a.stop.Store(true)

	for _, sub := range a.subs {
		_ = a.bus.Unsubscribe(ctx, sub.topic, sub.id)
	}

	waitErr := wrapper.WaitForHandlers(ctx, &a.wg, a.timeout, a.logger)

	if a.closeFn != nil {
		if err := a.closeFn(); err != nil {
			return err
		}
	}

	return waitErr
}

func (a *ConsumerAdapter) wrap(name, topic string, handler func(context.Context, []byte) error) func(context.Context, []byte) error {
	wrapped := wrapper.WrapHandler(name, topic, &a.wg, a.logger, handler)
	return func(ctx context.Context, payload []byte) error {
		if a.stop.Load() {
			return context.Canceled
		}
		if a.ctx != nil {
			if err := a.ctx.Err(); err != nil {
				return err
			}
		}
		consumerGroup := a.consumerGroupByName(name)
		ctx = message.WithHeaders(ctx, map[string]string{
			"consumer_group": consumerGroup,
		})
		return wrapped(ctx, payload)
	}
}

func (a *ConsumerAdapter) consumerGroupByName(name string) string {
	for _, spec := range a.handlers {
		if spec.Name == name {
			return spec.ConsumerGroup
		}
	}
	return ""
}
