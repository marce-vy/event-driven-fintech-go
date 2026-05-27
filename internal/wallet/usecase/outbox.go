package wallet

import (
	"context"
	"encoding/json"
	"fmt"
)

const (
	WalletAggregateType = "wallet"
	OutboxStatePending  = "pending"

	TypeWalletDebited = "WalletDebited"
)

// OutboxEvent is the application-level representation of a pending wallet
// outbox event. Infrastructure adapters own persistence-specific mapping.
type OutboxEvent struct {
	EventID        string
	AggregateType  string
	AggregateID    string
	EventType      string
	Payload        json.RawMessage
	LifecycleState string
}

// OutboxWriter stores wallet outbox events without exposing SQL or driver
// transaction types to the wallet usecase.
type OutboxWriter interface {
	CreateOutboxEvent(ctx context.Context, event OutboxEvent) error
}

func NewWalletDebitedOutboxEvent(eventID string, evt WalletDebited) (OutboxEvent, error) {
	payload, err := json.Marshal(struct {
		Type      string `json:"type"`
		Version   string `json:"version"`
		PaymentID string `json:"payment_id"`
		WalletID  string `json:"wallet_id"`
		Amount    int64  `json:"amount"`
		Currency  string `json:"currency"`
	}{
		Type:      TypeWalletDebited,
		Version:   "v1",
		PaymentID: evt.PaymentID,
		WalletID:  string(evt.WalletID),
		Amount:    evt.AmountMinor,
		Currency:  evt.Currency,
	})
	if err != nil {
		return OutboxEvent{}, fmt.Errorf("build wallet outbox payload: %w", err)
	}
	return OutboxEvent{
		EventID:        eventID,
		AggregateType:  WalletAggregateType,
		AggregateID:    evt.PaymentID,
		EventType:      TypeWalletDebited,
		Payload:        payload,
		LifecycleState: OutboxStatePending,
	}, nil
}
