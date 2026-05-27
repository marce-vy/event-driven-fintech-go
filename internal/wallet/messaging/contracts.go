package messaging

const (
	TypeWalletDebited        = "WalletDebited"
	TypeWalletDebitRejected  = "WalletDebitRejected"
	TypeWalletDebitRequested = "WalletDebitRequested"
)

type WalletDebitedV1 struct {
	Type      string `json:"type"`
	Version   string `json:"version,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	PaymentID string `json:"payment_id"`
	WalletID  string `json:"wallet_id"`
	Amount    int64  `json:"amount"`
	Currency  string `json:"currency"`
}

type WalletDebitRejectedV1 struct {
	Type      string `json:"type"`
	Version   string `json:"version,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	PaymentID string `json:"payment_id"`
	WalletID  string `json:"wallet_id"`
	Amount    int64  `json:"amount"`
	Currency  string `json:"currency"`
	Reason    string `json:"reason"`
}

type WalletDebitRequestedV1 struct {
	Type           string `json:"type"`
	Version        string `json:"version,omitempty"`
	MessageID      string `json:"message_id,omitempty"`
	PaymentID      string `json:"payment_id"`
	WalletID       string `json:"wallet_id"`
	Amount         int64  `json:"amount"`
	Currency       string `json:"currency"`
	IdempotencyKey string `json:"idempotency_key"`
}
