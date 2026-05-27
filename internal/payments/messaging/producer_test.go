package messaging

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
	payments "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
)

type captureBus struct {
	published []message.Message
}

func (b *captureBus) Publish(_ context.Context, msg message.Message) error {
	b.published = append(b.published, msg)
	return nil
}

func TestPaymentCommandPublisher_PublishPaymentRequested_MessageIDInPayloadAndHeader(t *testing.T) {
	bus := &captureBus{}
	publisher := NewPaymentCommandPublisher(bus)

	err := publisher.PublishPaymentRequested(context.Background(), payments.PaymentRequested{
		PaymentID:   domain.PaymentID("pay_123"),
		UserID:      "user_1",
		WalletID:    "wallet_1",
		ServiceID:   "service_1",
		AmountMinor: 1000,
		Currency:    "MXN",
		Idempotency: "idem_123",
	})
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(bus.published) != 1 {
		t.Fatalf("expected 1 message, got %d", len(bus.published))
	}

	msg := bus.published[0]
	if msg.Headers["message_id"] == "" {
		t.Fatal("expected message_id header to be set")
	}

	var decoded map[string]any
	if err := json.Unmarshal(msg.Value, &decoded); err != nil {
		t.Fatalf("expected message value to be valid JSON, got %v", err)
	}
	if decoded["message_id"] == "" {
		t.Fatalf("expected message payload to include message_id, got %v", decoded["message_id"])
	}
}
