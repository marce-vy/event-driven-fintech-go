package app

import (
	"context"
	"testing"

	inmemorydb "github.com/marce-vy/event-driven-fintech-go/internal/infra/db/inmemory"
	"github.com/marce-vy/event-driven-fintech-go/internal/infra/eventbus/inmemory"
)

// Verifica que Shutdown desuscribe por topic correcto y limpia el bus in-memory.
func TestShutdown_UnsubscribesAllTopics(t *testing.T) {
	application := NewInMemoryApp()

	if err := application.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}

	topics := []string{
		"payments.commands",
		"wallet.commands",
		"wallet.events",
		"gateway.commands",
		"gateway.events",
	}

	for _, topic := range topics {
		if got := application.Bus.SubscriberCount(topic); got != 0 {
			t.Fatalf("expected zero subscribers for topic %s, got %d", topic, got)
		}
	}
}

func TestShutdown_ClosesExternalResources(t *testing.T) {
	called := 0
	application := NewAppWithRepos(
		inmemorydb.NewPaymentsRepository(),
		inmemorydb.NewWalletRepository(),
		inmemory.NewBus(),
		WithCloseFn(func() error {
			called++
			return nil
		}),
	)

	if err := application.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown failed: %v", err)
	}

	if called != 1 {
		t.Fatalf("expected close fn called once, got %d", called)
	}
}

func TestStartSubscriptions_RegistersAllTopics(t *testing.T) {
	application := NewInMemoryApp()

	application.StartSubscriptions(context.Background())

	topics := []string{
		"payments.commands",
		"wallet.commands",
		"wallet.events",
		"gateway.commands",
		"gateway.events",
	}

	for _, topic := range topics {
		if got := application.Bus.SubscriberCount(topic); got != 1 {
			t.Fatalf("expected one subscriber for topic %s, got %d", topic, got)
		}
	}
}
