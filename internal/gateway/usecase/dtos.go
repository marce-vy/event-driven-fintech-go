package gateway

// ChargeSucceeded es el evento interno de éxito de cargo.
type ChargeSucceeded struct {
	PaymentID string
	ChargeID  string
}

// ChargeFailed es el evento interno de fallo de cargo.
type ChargeFailed struct {
	PaymentID string
	Reason    string
}

// ChargeRequested es el comando interno de cargo al PSP (sin campos de transporte).
type ChargeRequested struct {
	PaymentID      string
	Amount         int64
	Currency       string
	Description    string
	ServiceID      string
	IdempotencyKey string
}

// ChargeRequest representa la solicitud de cargo hacia el PSP (scope Gateway).
type ChargeRequest struct {
	PaymentID      string
	Amount         int64  // en unidades menores (centavos)
	Currency       string // ISO 4217
	Description    string
	IdempotencyKey string
	CallbackURL    string
}

// ChargeResult representa la respuesta del PSP.
type ChargeResult struct {
	ChargeID string // ID de la transacción en el PSP
	Status   string // "pending", "approved", "declined", etc.
}

// PSPWebhook es el tipo interno (agnóstico al transporte) para eventos entrantes del PSP.
type PSPWebhook struct {
	ChargeID  string
	PaymentID string
	Status    string
	Amount    float64
	Currency  string
	EventID   string
	Timestamp string
	Signature string
	Version   string
}
