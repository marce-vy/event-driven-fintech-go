package inmemory

import (
	"context"
	"testing"
)

func TestBus_PublishSubscribe(t *testing.T) {
	bus := NewBus()
	ctx := context.Background()

	got := 0
	_, err := bus.Subscribe(ctx, "payments.events", func(_ context.Context, _ []byte) error {
		got++
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe error: %v", err)
	}
	if err := bus.Publish(ctx, "payments.events", []byte("evt")); err != nil {
		t.Fatalf("Publish error: %v", err)
	}
	if got != 1 {
		t.Fatalf("want handler called once, got=%d", got)
	}
}
