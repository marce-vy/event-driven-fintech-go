package payments

import (
	"encoding/json"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

func TestNewPaymentRequestedOutboxEvent_BuildsPendingPaymentEvent(t *testing.T) {
	eventID := "evt-payment-requested"
	paymentID := domain.PaymentID("pay-123")
	evt := PaymentRequested{
		PaymentID:   paymentID,
		UserID:      "user-1",
		WalletID:    "wallet-1",
		ServiceID:   "svc-1",
		AmountMinor: 1500,
		Currency:    "MXN",
		Idempotency: string(paymentID),
	}

	outboxEvent, err := NewPaymentRequestedOutboxEvent(eventID, evt)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	assertPaymentOutboxEnvelope(t, outboxEvent, eventID, string(paymentID), TypePaymentRequested)

	var payload struct {
		Type        string `json:"type"`
		Version     string `json:"version"`
		PaymentID   string `json:"payment_id"`
		UserID      string `json:"user_id"`
		WalletID    string `json:"wallet_id"`
		ServiceID   string `json:"service_id"`
		Amount      int64  `json:"amount"`
		Currency    string `json:"currency"`
		Idempotency string `json:"idempotency_key"`
	}
	if err := json.Unmarshal(outboxEvent.Payload, &payload); err != nil {
		t.Fatalf("payload should be valid JSON: %v", err)
	}
	if payload.Type != TypePaymentRequested {
		t.Fatalf("expected payload type %q, got %q", TypePaymentRequested, payload.Type)
	}
	if payload.Version != "v1" {
		t.Fatalf("expected payload version v1, got %q", payload.Version)
	}
	if payload.PaymentID != string(paymentID) {
		t.Fatalf("expected payload payment_id %q, got %q", paymentID, payload.PaymentID)
	}
	if payload.WalletID != evt.WalletID || payload.Amount != evt.AmountMinor || payload.Currency != evt.Currency {
		t.Fatalf("payload does not match existing outbound event: %+v", payload)
	}
	if payload.Idempotency != evt.Idempotency {
		t.Fatalf("expected idempotency %q, got %q", evt.Idempotency, payload.Idempotency)
	}
}

func TestPaymentOutboxBuilders_MatchExistingOutboundContracts(t *testing.T) {
	tests := []struct {
		name            string
		event           OutboxEvent
		wantEventID     string
		wantPaymentID   string
		wantEventType   string
		assertPayloadFn func(t *testing.T, payload json.RawMessage)
	}{
		{
			name:          "wallet debit requested",
			event:         mustBuildWalletDebitRequestedOutboxEvent(t),
			wantEventID:   "evt-wallet-debit",
			wantPaymentID: "pay-123",
			wantEventType: TypeWalletDebitRequested,
			assertPayloadFn: func(t *testing.T, payload json.RawMessage) {
				t.Helper()
				var got struct {
					Type           string `json:"type"`
					Version        string `json:"version"`
					PaymentID      string `json:"payment_id"`
					WalletID       string `json:"wallet_id"`
					Amount         int64  `json:"amount"`
					Currency       string `json:"currency"`
					IdempotencyKey string `json:"idempotency_key"`
				}
				if err := json.Unmarshal(payload, &got); err != nil {
					t.Fatalf("payload should be valid JSON: %v", err)
				}
				if got.Type != TypeWalletDebitRequested || got.Version != "v1" || got.PaymentID != "pay-123" ||
					got.WalletID != "wallet-1" || got.Amount != 1500 || got.Currency != "MXN" || got.IdempotencyKey != "pay-123:debit" {
					t.Fatalf("unexpected wallet debit requested payload: %+v", got)
				}
			},
		},
		{
			name:          "gateway charge requested",
			event:         mustBuildGatewayChargeRequestedOutboxEvent(t),
			wantEventID:   "evt-gateway-charge",
			wantPaymentID: "pay-123",
			wantEventType: TypeGatewayChargeRequested,
			assertPayloadFn: func(t *testing.T, payload json.RawMessage) {
				t.Helper()
				var got struct {
					Type      string `json:"type"`
					Version   string `json:"version"`
					PaymentID string `json:"payment_id"`
					Amount    int64  `json:"amount"`
					Currency  string `json:"currency"`
				}
				if err := json.Unmarshal(payload, &got); err != nil {
					t.Fatalf("payload should be valid JSON: %v", err)
				}
				if got.Type != TypeGatewayChargeRequested || got.Version != "v1" || got.PaymentID != "pay-123" ||
					got.Amount != 1500 || got.Currency != "MXN" {
					t.Fatalf("unexpected gateway charge requested payload: %+v", got)
				}
			},
		},
		{
			name:          "payment completed",
			event:         mustBuildPaymentCompletedOutboxEvent(t),
			wantEventID:   "evt-payment-completed",
			wantPaymentID: "pay-123",
			wantEventType: TypePaymentCompleted,
			assertPayloadFn: func(t *testing.T, payload json.RawMessage) {
				t.Helper()
				var got struct {
					Type      string `json:"type"`
					Version   string `json:"version"`
					PaymentID string `json:"payment_id"`
					Amount    int64  `json:"amount"`
					Currency  string `json:"currency"`
					ChargeID  string `json:"charge_id"`
				}
				if err := json.Unmarshal(payload, &got); err != nil {
					t.Fatalf("payload should be valid JSON: %v", err)
				}
				if got.Type != TypePaymentCompleted || got.Version != "v1" || got.PaymentID != "pay-123" ||
					got.Amount != 1500 || got.Currency != "MXN" || got.ChargeID != "ch-1" {
					t.Fatalf("unexpected payment completed payload: %+v", got)
				}
			},
		},
		{
			name:          "payment failed",
			event:         mustBuildPaymentFailedOutboxEvent(t),
			wantEventID:   "evt-payment-failed",
			wantPaymentID: "pay-123",
			wantEventType: TypePaymentFailed,
			assertPayloadFn: func(t *testing.T, payload json.RawMessage) {
				t.Helper()
				var got struct {
					Type      string `json:"type"`
					Version   string `json:"version"`
					PaymentID string `json:"payment_id"`
					Reason    string `json:"reason"`
				}
				if err := json.Unmarshal(payload, &got); err != nil {
					t.Fatalf("payload should be valid JSON: %v", err)
				}
				if got.Type != TypePaymentFailed || got.Version != "v1" || got.PaymentID != "pay-123" || got.Reason != "INSUFFICIENT_FUNDS" {
					t.Fatalf("unexpected payment failed payload: %+v", got)
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertPaymentOutboxEnvelope(t, tt.event, tt.wantEventID, tt.wantPaymentID, tt.wantEventType)
			tt.assertPayloadFn(t, tt.event.Payload)
		})
	}
}

func mustBuildWalletDebitRequestedOutboxEvent(t *testing.T) OutboxEvent {
	t.Helper()
	event, err := NewWalletDebitRequestedOutboxEvent("evt-wallet-debit", WalletDebitRequested{
		PaymentID:   "pay-123",
		WalletID:    "wallet-1",
		AmountMinor: 1500,
		Currency:    "MXN",
		Idempotency: "pay-123:debit",
	})
	return mustBuildPaymentOutboxEvent(t, event, err)
}

func mustBuildGatewayChargeRequestedOutboxEvent(t *testing.T) OutboxEvent {
	t.Helper()
	event, err := NewGatewayChargeRequestedOutboxEvent("evt-gateway-charge", GatewayChargeRequested{
		PaymentID: "pay-123",
		Amount:    1500,
		Currency:  "MXN",
	})
	return mustBuildPaymentOutboxEvent(t, event, err)
}

func mustBuildPaymentCompletedOutboxEvent(t *testing.T) OutboxEvent {
	t.Helper()
	event, err := NewPaymentCompletedOutboxEvent("evt-payment-completed", PaymentCompleted{
		PaymentID: "pay-123",
		Amount:    1500,
		Currency:  "MXN",
		ChargeID:  "ch-1",
	})
	return mustBuildPaymentOutboxEvent(t, event, err)
}

func mustBuildPaymentFailedOutboxEvent(t *testing.T) OutboxEvent {
	t.Helper()
	event, err := NewPaymentFailedOutboxEvent("evt-payment-failed", PaymentFailed{
		PaymentID: "pay-123",
		Reason:    "INSUFFICIENT_FUNDS",
	})
	return mustBuildPaymentOutboxEvent(t, event, err)
}

func mustBuildPaymentOutboxEvent(t *testing.T, event OutboxEvent, err error) OutboxEvent {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	return event
}

func assertPaymentOutboxEnvelope(t *testing.T, event OutboxEvent, eventID, paymentID, eventType string) {
	t.Helper()

	if event.EventID != eventID {
		t.Fatalf("expected event id %q, got %q", eventID, event.EventID)
	}
	if event.AggregateType != PaymentAggregateType {
		t.Fatalf("expected aggregate type %q, got %q", PaymentAggregateType, event.AggregateType)
	}
	if event.AggregateID != paymentID {
		t.Fatalf("expected aggregate id %q, got %q", paymentID, event.AggregateID)
	}
	if event.EventType != eventType {
		t.Fatalf("expected event type %q, got %q", eventType, event.EventType)
	}
	if event.LifecycleState != OutboxStatePending {
		t.Fatalf("expected lifecycle state %q, got %q", OutboxStatePending, event.LifecycleState)
	}
	if !json.Valid(event.Payload) {
		t.Fatalf("payload should be valid JSON: %s", string(event.Payload))
	}
}
