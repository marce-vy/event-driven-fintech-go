package messaging

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/wrapper"
)

type fakeBus struct {
	mu   sync.Mutex
	seq  int
	subs map[string]map[string]func(context.Context, []byte) error
}

func newFakeBus() *fakeBus {
	return &fakeBus{
		subs: make(map[string]map[string]func(context.Context, []byte) error),
	}
}

func (b *fakeBus) Subscribe(_ context.Context, topic string, handler func(context.Context, []byte) error) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.seq++
	id := "sub-" + itoa(b.seq)
	if b.subs[topic] == nil {
		b.subs[topic] = make(map[string]func(context.Context, []byte) error)
	}
	b.subs[topic][id] = handler
	return id, nil
}

func (b *fakeBus) Unsubscribe(_ context.Context, topic, subscriptionID string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.subs[topic] != nil {
		delete(b.subs[topic], subscriptionID)
	}
	return nil
}

func (b *fakeBus) dispatch(topic string, ctx context.Context, payload []byte) error {
	b.mu.Lock()
	var handler func(context.Context, []byte) error
	for _, h := range b.subs[topic] {
		handler = h
		break
	}
	b.mu.Unlock()
	if handler != nil {
		return handler(ctx, payload)
	}
	return nil
}

func TestAdapter_DoesNotStartWhenCtxCanceled(t *testing.T) {
	bus := newFakeBus()
	called := 0

	specs := []HandlerSpec{
		{
			Name:  "Test",
			Topic: "topic",
			Handler: func(ctx context.Context, payload []byte) error {
				called++
				return nil
			},
		},
	}

	adapter := NewConsumerAdapter(bus, specs, 50*time.Millisecond, nil, nil)
	if err := adapter.Run(context.Background()); err != nil {
		t.Fatalf("run failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := bus.dispatch("topic", ctx, []byte(`{}`))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if called != 0 {
		t.Fatalf("expected handler not called on canceled ctx")
	}
}

func TestAdapter_ShutdownWaitsForHandlers(t *testing.T) {
	bus := newFakeBus()
	started := make(chan struct{})
	release := make(chan struct{})

	specs := []HandlerSpec{
		{
			Name:  "Blocker",
			Topic: "topic",
			Handler: func(ctx context.Context, payload []byte) error {
				close(started)
				<-release
				return nil
			},
		},
	}

	adapter := NewConsumerAdapter(bus, specs, 200*time.Millisecond, nil, nil)
	if err := adapter.Run(context.Background()); err != nil {
		t.Fatalf("run failed: %v", err)
	}

	go func() {
		_ = bus.dispatch("topic", context.Background(), []byte(`{}`))
	}()

	<-started

	done := make(chan struct{})
	go func() {
		_ = adapter.Shutdown(context.Background())
		close(done)
	}()

	select {
	case <-done:
		t.Fatalf("shutdown returned before handler finished")
	case <-time.After(20 * time.Millisecond):
	}

	close(release)

	select {
	case <-done:
	case <-time.After(100 * time.Millisecond):
		t.Fatalf("shutdown did not return after handler finished")
	}
}

func TestAdapter_ShutdownTimesOut(t *testing.T) {
	bus := newFakeBus()
	block := make(chan struct{})
	started := make(chan struct{})

	specs := []HandlerSpec{
		{
			Name:  "Blocker",
			Topic: "topic",
			Handler: func(ctx context.Context, payload []byte) error {
				close(started)
				<-block
				return nil
			},
		},
	}

	adapter := NewConsumerAdapter(bus, specs, 10*time.Millisecond, nil, nil)
	if err := adapter.Run(context.Background()); err != nil {
		t.Fatalf("run failed: %v", err)
	}

	go func() {
		_ = bus.dispatch("topic", context.Background(), []byte(`{}`))
	}()

	<-started

	err := adapter.Shutdown(context.Background())
	if !errors.Is(err, wrapper.ErrWaitTimeout) {
		t.Fatalf("expected ErrWaitTimeout, got %v", err)
	}
}

func TestAdapter_NoWGAfterShutdownBegins(t *testing.T) {
	bus := newFakeBus()
	called := 0

	specs := []HandlerSpec{
		{
			Name:  "Late",
			Topic: "topic",
			Handler: func(ctx context.Context, payload []byte) error {
				called++
				return nil
			},
		},
	}

	adapter := NewConsumerAdapter(bus, specs, 10*time.Millisecond, nil, nil)
	if err := adapter.Run(context.Background()); err != nil {
		t.Fatalf("run failed: %v", err)
	}

	_ = adapter.Shutdown(context.Background())

	err := bus.dispatch("topic", context.Background(), []byte(`{}`))
	if err != nil && !errors.Is(err, context.Canceled) {
		t.Fatalf("expected nil or context.Canceled, got %v", err)
	}
	if called != 0 {
		t.Fatalf("expected handler not called after shutdown begins")
	}
}

func TestAdapter_InjectsConsumerGroupInContextAndLogs(t *testing.T) {
	bus := newFakeBus()
	logger := &bufferLogger{}
	gotGroup := ""

	specs := []HandlerSpec{
		{
			Name:          "PaymentCommands",
			Topic:         "payments.commands",
			ConsumerGroup: "payments-cg",
			Handler: func(ctx context.Context, payload []byte) error {
				gotGroup = message.Header(ctx, "consumer_group")
				return nil
			},
		},
	}

	adapter := NewConsumerAdapter(bus, specs, 50*time.Millisecond, logger, nil)
	if err := adapter.Run(context.Background()); err != nil {
		t.Fatalf("run failed: %v", err)
	}

	if err := bus.dispatch("payments.commands", context.Background(), []byte(`{}`)); err != nil {
		t.Fatalf("dispatch failed: %v", err)
	}

	if gotGroup != "payments-cg" {
		t.Fatalf("expected consumer_group payments-cg in handler context, got %q", gotGroup)
	}
	if !strings.Contains(logger.buf.String(), "consumer_group=\"payments-cg\"") {
		t.Fatalf("expected logs to include consumer_group, got: %s", logger.buf.String())
	}
}

type bufferLogger struct {
	buf bytes.Buffer
}

func (l *bufferLogger) Printf(format string, v ...any) {
	_, _ = l.buf.WriteString(strings.TrimSpace(fmt.Sprintf(format, v...)) + "\n")
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
