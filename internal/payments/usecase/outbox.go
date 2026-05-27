package payments

import (
	"context"
	"encoding/json"
	"fmt"
)

const (
	PaymentAggregateType = "payment"
	OutboxStatePending   = "pending"

	TypePaymentRequested       = "PaymentRequested"
	TypeWalletDebitRequested   = "WalletDebitRequested"
	TypeGatewayChargeRequested = "GatewayChargeRequested"
	TypePaymentCompleted       = "PaymentCompleted"
	TypePaymentFailed          = "PaymentFailed"
)

// OutboxEvent is the application-level representation of a pending payment
// outbox event. Infrastructure adapters own persistence-specific mapping.
type OutboxEvent struct {
	EventID        string
	AggregateType  string
	AggregateID    string
	EventType      string
	Payload        json.RawMessage
	LifecycleState string
}

// OutboxWriter stores payment outbox events without exposing SQL or driver
// transaction types to the payments usecase.
type OutboxWriter interface {
	CreateOutboxEvent(ctx context.Context, event OutboxEvent) error
}

func NewPaymentRequestedOutboxEvent(eventID string, evt PaymentRequested) (OutboxEvent, error) {
	return newPaymentOutboxEvent(eventID, string(evt.PaymentID), TypePaymentRequested, struct {
		Type        string `json:"type"`
		Version     string `json:"version"`
		PaymentID   string `json:"payment_id"`
		UserID      string `json:"user_id,omitempty"`
		WalletID    string `json:"wallet_id"`
		ServiceID   string `json:"service_id,omitempty"`
		Amount      int64  `json:"amount"`
		Currency    string `json:"currency"`
		Idempotency string `json:"idempotency_key,omitempty"`
	}{
		Type:        TypePaymentRequested,
		Version:     "v1",
		PaymentID:   string(evt.PaymentID),
		UserID:      evt.UserID,
		WalletID:    evt.WalletID,
		ServiceID:   evt.ServiceID,
		Amount:      evt.AmountMinor,
		Currency:    evt.Currency,
		Idempotency: evt.Idempotency,
	})
}

func NewWalletDebitRequestedOutboxEvent(eventID string, evt WalletDebitRequested) (OutboxEvent, error) {
	return newPaymentOutboxEvent(eventID, evt.PaymentID, TypeWalletDebitRequested, struct {
		Type           string `json:"type"`
		Version        string `json:"version"`
		PaymentID      string `json:"payment_id"`
		WalletID       string `json:"wallet_id"`
		Amount         int64  `json:"amount"`
		Currency       string `json:"currency"`
		IdempotencyKey string `json:"idempotency_key"`
	}{
		Type:           TypeWalletDebitRequested,
		Version:        "v1",
		PaymentID:      evt.PaymentID,
		WalletID:       evt.WalletID,
		Amount:         evt.AmountMinor,
		Currency:       evt.Currency,
		IdempotencyKey: evt.Idempotency,
	})
}

func NewGatewayChargeRequestedOutboxEvent(eventID string, evt GatewayChargeRequested) (OutboxEvent, error) {
	return newPaymentOutboxEvent(eventID, evt.PaymentID, TypeGatewayChargeRequested, struct {
		Type      string `json:"type"`
		Version   string `json:"version"`
		PaymentID string `json:"payment_id"`
		Amount    int64  `json:"amount"`
		Currency  string `json:"currency"`
	}{
		Type:      TypeGatewayChargeRequested,
		Version:   "v1",
		PaymentID: evt.PaymentID,
		Amount:    evt.Amount,
		Currency:  evt.Currency,
	})
}

func NewPaymentCompletedOutboxEvent(eventID string, evt PaymentCompleted) (OutboxEvent, error) {
	return newPaymentOutboxEvent(eventID, evt.PaymentID, TypePaymentCompleted, struct {
		Type      string `json:"type"`
		Version   string `json:"version"`
		PaymentID string `json:"payment_id"`
		Amount    int64  `json:"amount"`
		Currency  string `json:"currency"`
		ChargeID  string `json:"charge_id"`
	}{
		Type:      TypePaymentCompleted,
		Version:   "v1",
		PaymentID: evt.PaymentID,
		Amount:    evt.Amount,
		Currency:  evt.Currency,
		ChargeID:  evt.ChargeID,
	})
}

func NewPaymentFailedOutboxEvent(eventID string, evt PaymentFailed) (OutboxEvent, error) {
	return newPaymentOutboxEvent(eventID, evt.PaymentID, TypePaymentFailed, struct {
		Type      string `json:"type"`
		Version   string `json:"version"`
		PaymentID string `json:"payment_id"`
		Reason    string `json:"reason"`
	}{
		Type:      TypePaymentFailed,
		Version:   "v1",
		PaymentID: evt.PaymentID,
		Reason:    evt.Reason,
	})
}

func newPaymentOutboxEvent(eventID, paymentID, eventType string, payload any) (OutboxEvent, error) {
	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return OutboxEvent{}, fmt.Errorf("build payment outbox payload: %w", err)
	}
	return OutboxEvent{
		EventID:        eventID,
		AggregateType:  PaymentAggregateType,
		AggregateID:    paymentID,
		EventType:      eventType,
		Payload:        rawPayload,
		LifecycleState: OutboxStatePending,
	}, nil
}
