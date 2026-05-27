package domain

import "time"

// ============================================================================
// PAYMENTS DOMAIN
// ============================================================================

type PaymentID string

type PaymentStatus string

const (
	PaymentStatusPending   PaymentStatus = "PENDING"
	PaymentStatusDebiting  PaymentStatus = "DEBITING"
	PaymentStatusCharging  PaymentStatus = "CHARGING"
	PaymentStatusSucceeded PaymentStatus = "SUCCEEDED"
	PaymentStatusFailed    PaymentStatus = "FAILED"
)

type GatewayStatus string

const (
	GatewayUnknown   GatewayStatus = "UNKNOWN"
	GatewayPending   GatewayStatus = "PENDING"
	GatewaySucceeded GatewayStatus = "SUCCEEDED"
	GatewayFailed    GatewayStatus = "FAILED"
)

// Payment representa el estado canónico de un pago.
type Payment struct {
	ID              PaymentID
	UserID          string
	WalletID        string
	ServiceID       string
	AmountMinor     int64  // monto en unidades menores (ej: centavos)
	Currency        string // ISO 4217 (MXN, etc.)
	Status          PaymentStatus
	GatewayStatus   GatewayStatus
	GatewayChargeID string
	FailureReason   string
	RetryCount      int
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

// ============================================================================
// WALLET DOMAIN
// ============================================================================

type WalletID string

type WalletStatus string

const (
	WalletStatusActive  WalletStatus = "ACTIVE"
	WalletStatusBlocked WalletStatus = "BLOCKED"
	WalletStatusClosed  WalletStatus = "CLOSED"
)

type Wallet struct {
	ID           WalletID
	UserID       string
	Currency     string
	BalanceMinor int64
	Status       WalletStatus
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type MovementType string

const (
	MovementDebit  MovementType = "DEBIT"
	MovementCredit MovementType = "CREDIT"
	MovementRefund MovementType = "REFUND"
)

type Movement struct {
	ID             string
	WalletID       WalletID
	Type           MovementType
	AmountMinor    int64
	Reason         string
	ReferenceType  string
	ReferenceID    string
	IdempotencyKey string
	CreatedAt      time.Time
}

// WalletDebitRequest representa el comando WalletDebitRequested.
type WalletDebitRequest struct {
	PaymentID      string
	WalletID       WalletID
	AmountMinor    int64
	Currency       string
	IdempotencyKey string
}
