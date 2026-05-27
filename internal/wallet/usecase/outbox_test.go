package wallet

import (
	"encoding/json"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

func TestNewWalletDebitedOutboxEvent_BuildsPendingWalletEvent(t *testing.T) {
	eventID := "evt-wallet-debited"
	paymentID := "pay-123"
	evt := WalletDebited{
		PaymentID:   paymentID,
		WalletID:    domain.WalletID("wallet-1"),
		AmountMinor: 1500,
		Currency:    "MXN",
	}

	outboxEvent, err := NewWalletDebitedOutboxEvent(eventID, evt)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if outboxEvent.EventID != eventID {
		t.Fatalf("expected event id %q, got %q", eventID, outboxEvent.EventID)
	}
	if outboxEvent.AggregateType != WalletAggregateType {
		t.Fatalf("expected aggregate type %q, got %q", WalletAggregateType, outboxEvent.AggregateType)
	}
	if outboxEvent.AggregateID != paymentID {
		t.Fatalf("expected aggregate id %q, got %q", paymentID, outboxEvent.AggregateID)
	}
	if outboxEvent.EventType != TypeWalletDebited {
		t.Fatalf("expected event type %q, got %q", TypeWalletDebited, outboxEvent.EventType)
	}
	if outboxEvent.LifecycleState != OutboxStatePending {
		t.Fatalf("expected lifecycle state %q, got %q", OutboxStatePending, outboxEvent.LifecycleState)
	}

	var payload struct {
		Type      string `json:"type"`
		Version   string `json:"version"`
		PaymentID string `json:"payment_id"`
		WalletID  string `json:"wallet_id"`
		Amount    int64  `json:"amount"`
		Currency  string `json:"currency"`
	}
	if err := json.Unmarshal(outboxEvent.Payload, &payload); err != nil {
		t.Fatalf("payload should be valid JSON: %v", err)
	}
	if payload.Type != TypeWalletDebited {
		t.Fatalf("expected payload type %q, got %q", TypeWalletDebited, payload.Type)
	}
	if payload.Version != "v1" {
		t.Fatalf("expected payload version v1, got %q", payload.Version)
	}
	if payload.PaymentID != paymentID {
		t.Fatalf("expected payload payment_id %q, got %q", paymentID, payload.PaymentID)
	}
	if payload.WalletID != string(evt.WalletID) || payload.Amount != evt.AmountMinor || payload.Currency != evt.Currency {
		t.Fatalf("payload does not match existing outbound event: %+v", payload)
	}
}
