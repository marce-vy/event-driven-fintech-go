package noop

import (
	ucgateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
	ucpayments "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
	ucwallet "github.com/marce-vy/event-driven-fintech-go/internal/wallet/usecase"
)

// GatewayLogger implementa gateway.Logger
type GatewayLogger struct{}

func NewGatewayLogger() *GatewayLogger { return &GatewayLogger{} }

func (l *GatewayLogger) With(_ ...any) ucgateway.Logger { return l }
func (l *GatewayLogger) Info(_ string, _ ...any)        {}
func (l *GatewayLogger) Error(_ string, _ ...any)       {}

// PaymentsLogger implementa payments.Logger
type PaymentsLogger struct{}

func NewPaymentsLogger() *PaymentsLogger { return &PaymentsLogger{} }

func (l *PaymentsLogger) With(_ ...any) ucpayments.Logger { return l }
func (l *PaymentsLogger) Info(_ string, _ ...any)         {}
func (l *PaymentsLogger) Error(_ string, _ ...any)        {}

// WalletLogger implementa wallet.Logger
type WalletLogger struct{}

func NewWalletLogger() *WalletLogger { return &WalletLogger{} }

func (l *WalletLogger) With(_ ...any) ucwallet.Logger { return l }
func (l *WalletLogger) Info(_ string, _ ...any)       {}
func (l *WalletLogger) Error(_ string, _ ...any)      {}

// Legacy NewLogger para compatibilidad - retorna gateway logger
func NewLogger() *GatewayLogger {
	return NewGatewayLogger()
}
