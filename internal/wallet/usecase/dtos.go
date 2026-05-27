package wallet

import "github.com/marce-vy/event-driven-fintech-go/internal/domain"

// WalletDebited es el evento interno (agnóstico al transporte) de débito exitoso.
type WalletDebited struct {
	PaymentID   string
	WalletID    domain.WalletID
	AmountMinor int64
	Currency    string
}

// WalletDebitRejected es el evento interno de débito rechazado.
type WalletDebitRejected struct {
	WalletDebited
	Reason string
}

// WalletDebitRequest es el comando interno para solicitar un débito de wallet.
type WalletDebitRequest struct {
	PaymentID      string
	WalletID       domain.WalletID
	AmountMinor    int64
	Currency       string
	IdempotencyKey string
}
