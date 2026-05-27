package payments

// DTO de respuesta
type response struct {
	PaymentID       string `json:"payment_id"`
	UserID          string `json:"user_id,omitempty"`
	WalletID        string `json:"wallet_id"`
	ServiceID       string `json:"service_id,omitempty"`
	AmountMinor     int64  `json:"amount_minor"`
	Currency        string `json:"currency"`
	Status          string `json:"status"`
	GatewayStatus   string `json:"gateway_status,omitempty"`
	GatewayChargeID string `json:"gateway_charge_id,omitempty"`
	FailureReason   string `json:"failure_reason,omitempty"`
	CreatedAt       string `json:"created_at"`
	UpdatedAt       string `json:"updated_at"`
}

type req struct {
	UserID      string `json:"user_id,omitempty"`
	AmountMinor int64  `json:"amount_minor"`
	WalletID    string `json:"wallet_id"`
	ServiceID   string `json:"service_id,omitempty"`
	Currency    string `json:"currency"`
}

type resp struct {
	PaymentID string `json:"payment_id"`
	Status    string `json:"status"`
}
