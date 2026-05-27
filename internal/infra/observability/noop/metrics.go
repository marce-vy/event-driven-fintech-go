package noop

import (
	ucgateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
	ucpayments "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
	ucwallet "github.com/marce-vy/event-driven-fintech-go/internal/wallet/usecase"
)

// GatewayMetrics implementa gateway.Metrics
type GatewayMetrics struct{}

func NewGatewayMetrics() *GatewayMetrics { return &GatewayMetrics{} }

func (m *GatewayMetrics) IncCounter(_ string, _ map[string]string, _ float64)       {}
func (m *GatewayMetrics) ObserveHistogram(_ string, _ map[string]string, _ float64) {}

// PaymentsMetrics implementa payments.Metrics
type PaymentsMetrics struct{}

func NewPaymentsMetrics() *PaymentsMetrics { return &PaymentsMetrics{} }

func (m *PaymentsMetrics) IncCounter(_ string, _ map[string]string, _ float64)       {}
func (m *PaymentsMetrics) ObserveHistogram(_ string, _ map[string]string, _ float64) {}

// WalletMetrics implementa wallet.Metrics
type WalletMetrics struct{}

func NewWalletMetrics() *WalletMetrics { return &WalletMetrics{} }

func (m *WalletMetrics) IncCounter(_ string, _ map[string]string, _ float64)       {}
func (m *WalletMetrics) ObserveHistogram(_ string, _ map[string]string, _ float64) {}

// Compile-time checks
var _ ucgateway.Metrics = (*GatewayMetrics)(nil)
var _ ucpayments.Metrics = (*PaymentsMetrics)(nil)
var _ ucwallet.Metrics = (*WalletMetrics)(nil)

// Legacy NewMetrics para compatibilidad - retorna gateway metrics
func NewMetrics() *GatewayMetrics {
	return NewGatewayMetrics()
}
