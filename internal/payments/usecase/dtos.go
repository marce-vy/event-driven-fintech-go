package payments

import (
	"context"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

// PaymentRequested representa el comando interno (agnóstico al transporte) que inicia el flujo de pago.
type PaymentRequested struct {
	PaymentID   domain.PaymentID
	UserID      string
	WalletID    string
	ServiceID   string
	AmountMinor int64
	Currency    string
	Idempotency string
}

// PaymentCommandPublisher publica comandos de payments hacia el bus.
// Se mantiene libre de detalles de transporte (type/version/json).
type PaymentCommandPublisher interface {
	PublishPaymentRequested(ctx context.Context, evt PaymentRequested) error
}

// GatewayChargeRequested es el comando interno desde payments hacia gateway.
type GatewayChargeRequested struct {
	PaymentID string
	Amount    int64
	Currency  string
}

// RequestPaymentInput es el comando de entrada para crear un pago (scope Payments).
type RequestPaymentInput struct {
	UserID      string
	WalletID    string
	ServiceID   string
	AmountMinor int64
	Currency    string
}

// WalletDebitRequested es el comando interno desde payments hacia wallet.
type WalletDebitRequested struct {
	PaymentID   string
	WalletID    string
	AmountMinor int64
	Currency    string
	Idempotency string
}

// PaymentCompleted es el evento interno de pago exitoso.
type PaymentCompleted struct {
	PaymentID string
	Amount    int64
	Currency  string
	ChargeID  string
}

// PaymentFailed es el evento interno de pago fallido.
type PaymentFailed struct {
	PaymentID string
	Reason    string
}
