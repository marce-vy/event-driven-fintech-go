package messaging

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
	wallet "github.com/marce-vy/event-driven-fintech-go/internal/wallet/usecase"
)

// WalletCommandService define las operaciones que el consumer necesita.
type WalletCommandService interface {
	HandleWalletDebitRequested(context.Context, wallet.WalletDebitRequest) error
}

// ProcessedStore manages consumer message idempotency.
type ProcessedStore interface {
	MarkIfNew(ctx context.Context, consumerGroup, messageID string, ttl time.Duration) (bool, error)
}

const (
	// ConsumerGroupWallet is the consumer group name for wallet BC
	ConsumerGroupWallet = "wallet-cg"
	// MessageTTL is how long a processed message ID is kept for deduplication
	MessageTTL = 24 * time.Hour
)

// Register devuelve el handler crudo para el topic wallet.commands.
func Register(walletSvc WalletCommandService, store ProcessedStore) (string, func(context.Context, []byte) error) {
	return "wallet.commands", newWalletCommandHandler(walletSvc, store)
}

func newWalletCommandHandler(walletSvc WalletCommandService, store ProcessedStore) func(context.Context, []byte) error {
	return func(ctx context.Context, payload []byte) error {
		var msg WalletDebitRequestedV1
		if err := json.Unmarshal(payload, &msg); err != nil {
			log.Printf("invalid WalletDebitRequested payload: %v", err)
			return errtax.Poison(err)
		}
		if msg.Type != TypeWalletDebitRequested {
			return errtax.Poison(errors.New("unexpected WalletDebitRequested type"))
		}
		if msg.Version != "" && msg.Version != "v1" {
			log.Printf("unsupported WalletDebitRequested version: %s", msg.Version)
			return errtax.Poison(errors.New("unsupported WalletDebitRequested version"))
		}

		messageID := message.Header(ctx, "message_id")
		// Check idempotency: only process if this message is new
		if store != nil && messageID != "" {
			isNew, err := store.MarkIfNew(ctx, ConsumerGroupWallet, messageID, MessageTTL)
			if err != nil {
				log.Printf("idempotency check failed: %v", err)
				return errtax.Retryable(err)
			}
			if !isNew {
				log.Printf("WalletDebitRequested duplicate: message_id=%s, payment_id=%s", messageID, msg.PaymentID)
				_ = message.SetHeader(ctx, "consume_status", "ignored")
				return nil // ACK duplicate
			}
		}

		cmd := wallet.WalletDebitRequest{
			PaymentID:      msg.PaymentID,
			WalletID:       domain.WalletID(msg.WalletID),
			AmountMinor:    msg.Amount,
			Currency:       msg.Currency,
			IdempotencyKey: msg.IdempotencyKey,
		}

		if err := walletSvc.HandleWalletDebitRequested(ctx, cmd); err != nil {
			log.Printf("handle WalletDebitRequested failed: %v", err)
			return err
		}

		return nil // process OK, ready to commit
	}
}
