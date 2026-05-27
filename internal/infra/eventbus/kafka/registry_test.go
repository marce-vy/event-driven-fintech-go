package kafka

import (
	"context"
	"testing"
)

func TestRegistryFind_ByTopicAndEventType(t *testing.T) {
	hCalled := false
	r := newRegistry([]HandlerSpec{
		{
			Name:      "WalletDebited",
			Topic:     "wallet.events",
			EventType: "WalletDebited",
			Handler: func(context.Context, []byte) error {
				hCalled = true
				return nil
			},
		},
	})

	h, ok := r.find("wallet.events", "WalletDebited")
	if !ok {
		t.Fatal("expected handler to be found")
	}
	if h.name != "" && h.name != "WalletDebited" {
		t.Fatalf("expected name WalletDebited or empty, got %q", h.name)
	}
	if err := h.handler(context.Background(), nil); err != nil {
		t.Fatalf("unexpected handler error: %v", err)
	}
	if !hCalled {
		t.Fatal("expected handler execution")
	}
}

func TestRegistryFind_FallbackToTopicDefault(t *testing.T) {
	called := false
	r := newRegistry([]HandlerSpec{
		{
			Name:      "GatewayEventsDefault",
			Topic:     "gateway.events",
			EventType: "",
			Handler: func(context.Context, []byte) error {
				called = true
				return nil
			},
		},
	})

	h, ok := r.find("gateway.events", "GatewayChargeSucceeded")
	if !ok {
		t.Fatal("expected fallback handler")
	}
	_ = h.handler(context.Background(), nil)
	if !called {
		t.Fatal("expected fallback handler execution")
	}
}

func TestEventTypeFromPayload(t *testing.T) {
	type tests struct {
		name    string
		payload []byte
		want    string
	}

	cases := []tests{
		{name: "valid", payload: []byte(`{"type":"PaymentRequested"}`), want: "PaymentRequested"},
		{name: "missing type", payload: []byte(`{"foo":"bar"}`), want: ""},
		{name: "invalid", payload: []byte(`{`), want: ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := eventTypeFromPayload(tc.payload); got != tc.want {
				t.Fatalf("expected %q, got %q", tc.want, got)
			}
		})
	}
}
