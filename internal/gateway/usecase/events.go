package gateway

// ChargeRequestedEvent representa el comando para cargar al PSP.
type ChargeRequestedEvent struct {
	Type           string `json:"type"` // "GatewayChargeRequested"
	PaymentID      string `json:"payment_id"`
	Amount         int64  `json:"amount"`
	Currency       string `json:"currency"`
	Description    string `json:"description,omitempty"`
	ServiceID      string `json:"service_id,omitempty"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

// ChargeSucceededEvent notifica que el PSP aprobó el cargo.
type ChargeSucceededEvent struct {
	Type      string `json:"type"` // "GatewayChargeSucceeded"
	PaymentID string `json:"payment_id"`
	ChargeID  string `json:"charge_id"` // ID del PSP
}

// ChargeFailedEvent notifica que el PSP rechazó el cargo.
type ChargeFailedEvent struct {
	Type      string `json:"type"` // "GatewayChargeFailed"
	PaymentID string `json:"payment_id"`
	Reason    string `json:"reason"`
}
