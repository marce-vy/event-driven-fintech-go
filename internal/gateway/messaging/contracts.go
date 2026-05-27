package messaging

const (
	TypeGatewayChargeSucceeded = "GatewayChargeSucceeded"
	TypeGatewayChargeFailed    = "GatewayChargeFailed"
	TypeGatewayChargeRequested = "GatewayChargeRequested"
)

type GatewayChargeSucceededV1 struct {
	Type      string `json:"type"`
	Version   string `json:"version,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	PaymentID string `json:"payment_id"`
	ChargeID  string `json:"charge_id"`
}

type GatewayChargeFailedV1 struct {
	Type      string `json:"type"`
	Version   string `json:"version,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	PaymentID string `json:"payment_id"`
	Reason    string `json:"reason"`
}

type GatewayChargeRequestedV1 struct {
	Type      string `json:"type"`
	Version   string `json:"version,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	PaymentID string `json:"payment_id"`
	Amount    int64  `json:"amount"`
	Currency  string `json:"currency"`
}

// GatewayEventV1 representa la vista común de eventos de gateway.
// Se usa para deserializar cuando el tipo específico se desconoce a priori.
type GatewayEventV1 struct {
	Type      string `json:"type"`
	Version   string `json:"version,omitempty"`
	MessageID string `json:"message_id,omitempty"`
	PaymentID string `json:"payment_id"`
	ChargeID  string `json:"charge_id,omitempty"`
	Reason    string `json:"reason,omitempty"`
}
