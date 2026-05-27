package gateway

import (
	"context"
	"fmt"
)

// PSPClient es el puerto para integrar la pasarela de pagos externa (PSP).
// La implementación real o fake vive en infra/gateway/.
type (
	PSPClient interface {
		CreateCharge(context.Context, ChargeRequest) (*ChargeResult, error)
	}

	// EventPublisher es un puerto para publicar eventos de dominio del Gateway.
	// ISP: Gateway solo necesita publicar sus eventos específicos.
	// La implementación concreta encapsula la serialización y el topic.
	EventPublisher interface {
		PublishChargeSucceeded(ctx context.Context, evt ChargeSucceeded) error
		PublishChargeFailed(ctx context.Context, evt ChargeFailed) error
	}

	// Logger es un puerto de logging simple para usar en los bordes del sistema.
	// Las implementaciones (zap, logrus, stdlib) viven en infra/observability.
	Logger interface {
		Info(msg string, kv ...any)
		Error(msg string, kv ...any)
	}

	// Metrics es un puerto mínimo para emitir contadores e histogramas.
	Metrics interface {
		IncCounter(name string, tags map[string]string, delta float64)
	}
)

// Gateway traduce comandos internos a llamadas salientes al PSP.
// Actúa como una capa de anticorrupción entre el dominio y el PSP externo.
// Para webhooks entrantes del PSP, usar WebhookProcessor.
type Gateway struct {
	psp     PSPClient
	bus     EventPublisher // ISP: Solo necesita publicar eventos
	log     Logger
	metrics Metrics
}

func NewGateway(psp PSPClient, bus EventPublisher, log Logger, metrics Metrics) *Gateway {
	return &Gateway{
		psp:     psp,
		bus:     bus,
		log:     log,
		metrics: metrics,
	}
}

// HandleChargeRequested procesa un comando de cargo al PSP.
// Este método implementa el paso del happy path donde:
// 1. Recibe el evento GatewayChargeRequested
// 2. Construye el request al PSP según el contrato
// 3. Llama al PSP
// 4. Publica GatewayChargeSucceeded o GatewayChargeFailed
func (a *Gateway) HandleChargeRequested(ctx context.Context, evt ChargeRequested) error {
	a.log.Info("gateway: processing charge request",
		"payment_id", evt.PaymentID,
		"amount", evt.Amount,
		"currency", evt.Currency,
	)

	// Construir request al PSP según el contrato del README
	req := buildChargeRequest(evt)

	// Llamar al PSP
	result, err := a.psp.CreateCharge(ctx, req)
	if err != nil {
		// Error al llamar al PSP -> publicar GatewayChargeFailed
		logChargeFailed(a.log, evt.PaymentID, err)
		trackChargeFailed(a.metrics)

		return a.bus.PublishChargeFailed(ctx, ChargeFailed{
			PaymentID: evt.PaymentID,
			Reason:    fmt.Sprintf("PSP_ERROR: %v", err),
		})
	}

	logChargeAccepted(a.log, evt.PaymentID, result)

	// PSP respondió correctamente (202 Accepted) -> publicar GatewayChargeSucceeded
	// Nota: En el flujo real, el webhook del PSP confirmaría el resultado final.
	// Para el happy path simplificado, asumimos éxito inmediato.
	a.metrics.IncCounter("gateway.charge.succeeded", nil, 1)
	return a.bus.PublishChargeSucceeded(ctx, ChargeSucceeded{
		PaymentID: evt.PaymentID,
		ChargeID:  result.ChargeID,
	})
}

func buildChargeRequest(evt ChargeRequested) ChargeRequest {
	return ChargeRequest{
		PaymentID:      evt.PaymentID,
		Amount:         evt.Amount,
		Currency:       evt.Currency,
		Description:    buildDescription(evt),
		IdempotencyKey: buildIdempotencyKey(evt),
		CallbackURL:    "https://mi-api/psp/webhook", // TODO: externalizar a config
	}
}

func logChargeFailed(log Logger, paymentID string, err error) {
	log.Error("gateway: PSP charge failed",
		"payment_id", paymentID,
		"error", err.Error(),
	)
}

func trackChargeFailed(metrics Metrics) {
	if metrics == nil {
		return
	}
	metrics.IncCounter("gateway.charge.failed", nil, 1)
}

func logChargeAccepted(log Logger, paymentID string, result *ChargeResult) {
	log.Info("gateway: PSP charge accepted",
		"payment_id", paymentID,
		"charge_id", result.ChargeID,
		"status", result.Status,
	)
}

// buildDescription genera una descripción legible para el cargo.
func buildDescription(evt ChargeRequested) string {
	if evt.Description != "" {
		return evt.Description
	}
	if evt.ServiceID != "" {
		return fmt.Sprintf("Pago servicio %s", evt.ServiceID)
	}

	return "Pago de servicio"
}

// buildIdempotencyKey genera una clave de idempotencia.
// Por defecto usa el payment_id, pero puede recibir una explícita.
func buildIdempotencyKey(evt ChargeRequested) string {
	if evt.IdempotencyKey != "" {
		return evt.IdempotencyKey
	}

	return evt.PaymentID
}
