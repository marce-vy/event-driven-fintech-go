package messaging

const (
	TopicPaymentsCommands = "payments.commands"
	TopicWalletEvents     = "wallet.events"

	TypePaymentRequested = "PaymentRequested"
	TypePaymentCompleted = "PaymentCompleted"
	TypePaymentFailed    = "PaymentFailed"
)

type PaymentRequestedV1 struct {
	Type        string `json:"type"`
	Version     string `json:"version,omitempty"`
	MessageID   string `json:"message_id,omitempty"`
	PaymentID   string `json:"payment_id"`
	UserID      string `json:"user_id,omitempty"`
	WalletID    string `json:"wallet_id"`
	ServiceID   string `json:"service_id,omitempty"`
	Amount      int64  `json:"amount"`
	Currency    string `json:"currency"`
	Idempotency string `json:"idempotency_key,omitempty"`
}

// WalletEventMessage representa la vista común de eventos de wallet para payments.
type WalletEventMessage struct {
	Type      string `json:"type"`
	Version   string `json:"version,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	PaymentID string `json:"payment_id"`
	Reason    string `json:"reason,omitempty"`
}

type PaymentCompletedV1 struct {
	Type      string `json:"type"`
	Version   string `json:"version,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	PaymentID string `json:"payment_id"`
	Amount    int64  `json:"amount"`
	Currency  string `json:"currency"`
	ChargeID  string `json:"charge_id"`
}

type PaymentFailedV1 struct {
	Type      string `json:"type"`
	Version   string `json:"version,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	PaymentID string `json:"payment_id"`
	Reason    string `json:"reason"`
}

// envelope captura los metadatos mínimos del mensaje.
type envelope struct {
	Type    string `json:"type"`
	Version string `json:"version,omitempty"`
}
