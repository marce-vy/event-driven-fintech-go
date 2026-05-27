package gateway

import (
	"context"
	"errors"
	"fmt"
)

// ErrAlreadyProcessed indica que el evento ya fue procesado (duplicado).
var ErrAlreadyProcessed = errors.New("event already processed")

// IdempotencyChecker valida que un evento no haya sido procesado previamente.
// Implementaciones posibles: InMemory, Redis, DB.
type IdempotencyChecker interface {
	// MarkProcessed registra un evento como procesado.
	// Retorna ErrAlreadyProcessed si el evento ya fue registrado.
	// Retorna nil si se registró correctamente o si eventID está vacío.
	MarkProcessed(ctx context.Context, eventID string) error
}

// WebhookProcessor procesa webhooks entrantes del PSP externo.
// Separado de Gateway que maneja llamadas salientes al PSP.
type WebhookProcessor struct {
	log         Logger
	metrics     Metrics
	idempotency IdempotencyChecker
	handlers    map[string]statusHandler
}

// WebhookProcessorConfig configura el procesador de webhooks.
type WebhookProcessorConfig struct {
	Log         Logger
	Metrics     Metrics
	Idempotency IdempotencyChecker
	Handlers    map[string]statusHandler
}

func NewWebhookProcessor(cfg WebhookProcessorConfig) *WebhookProcessor {
	return &WebhookProcessor{
		log:         cfg.Log,
		metrics:     cfg.Metrics,
		idempotency: cfg.Idempotency,
		handlers:    cfg.Handlers,
	}
}

// NewDefaultWebhookProcessor crea un procesador con handlers por defecto que publican al bus.
func NewDefaultWebhookProcessor(bus EventPublisher, log Logger, metrics Metrics, idempotency IdempotencyChecker) *WebhookProcessor {
	return NewWebhookProcessor(WebhookProcessorConfig{
		Log:         log,
		Metrics:     metrics,
		Idempotency: idempotency,
		Handlers:    NewDefaultStatusHandlers(bus, log, metrics),
	})
}

// statusNormalizer mapea estados del PSP a estados internos normalizados.
// Según README sección 5.4:
// - "approved", "authorized" → succeeded
// - "declined", "error" → failed
// - "pending_review", "pending" → pending
var statusNormalizer = map[string]string{
	"approved":       "succeeded",
	"authorized":     "succeeded",
	"succeeded":      "succeeded",
	"completed":      "succeeded",
	"declined":       "failed",
	"error":          "failed",
	"rejected":       "failed",
	"failed":         "failed",
	"pending":        "pending",
	"pending_review": "pending",
	"processing":     "pending",
}

// statusHandler define la firma de las funciones que procesan cada estado normalizado.
type statusHandler func(ctx context.Context, w *WebhookProcessor, payload PSPWebhook) error

// HandlePSPWebhook procesa un webhook del PSP externo.
// Responsabilidades:
// 1. Validar idempotencia (event_id)
// 2. Normalizar estado del PSP → evento interno
// 3. Publicar GatewayChargeSucceeded o GatewayChargeFailed
func (w *WebhookProcessor) HandlePSPWebhook(ctx context.Context, payload PSPWebhook) error {
	logWebhookReceived(w.log, payload)

	// Validar idempotencia: verificar que no hayamos procesado este event_id
	if err := w.idempotency.MarkProcessed(ctx, payload.EventID); err != nil {
		if err == ErrAlreadyProcessed {
			w.log.Info("webhook_processor: webhook already processed (idempotent)",
				"event_id", payload.EventID,
			)
			return nil // No es error, simplemente ya lo procesamos
		}

		return fmt.Errorf("idempotency check failed: %w", err)
	}

	// Normalizar estado del PSP usando el mapa
	handler, err := w.getHandlerForStatus(payload.Status, payload.ChargeID)
	if err != nil {
		return err
	}

	// Ejecutar el handler correspondiente
	return handler(ctx, w, payload)
}

// NewDefaultStatusHandlers crea los handlers por defecto que publican eventos al bus.
func NewDefaultStatusHandlers(bus EventPublisher, log Logger, metrics Metrics) map[string]statusHandler {
	return map[string]statusHandler{
		"succeeded": succeededHandler(bus, metrics),
		"failed":    failedHandler(bus, metrics),
		"pending":   pendingHandler(log),
	}
}

// succeededHandler crea un handler para estados "succeeded" que publica al bus.
func succeededHandler(bus EventPublisher, metrics Metrics) statusHandler {
	return func(ctx context.Context, w *WebhookProcessor, payload PSPWebhook) error {
		if err := bus.PublishChargeSucceeded(ctx, ChargeSucceeded{
			PaymentID: payload.PaymentID,
			ChargeID:  payload.ChargeID,
		}); err != nil {
			return fmt.Errorf("publish ChargeSucceededEvent: %w", err)
		}

		metrics.IncCounter("gateway.webhook.succeeded", nil, 1)
		return nil
	}
}

// failedHandler crea un handler para estados "failed" que publica al bus.
func failedHandler(bus EventPublisher, metrics Metrics) statusHandler {
	return func(ctx context.Context, w *WebhookProcessor, payload PSPWebhook) error {
		reason := fmt.Sprintf("PSP_DECLINED: %s", payload.Status)
		if err := bus.PublishChargeFailed(ctx, ChargeFailed{
			PaymentID: payload.PaymentID,
			Reason:    reason,
		}); err != nil {
			return fmt.Errorf("publish ChargeFailedEvent: %w", err)
		}

		metrics.IncCounter("gateway.webhook.failed", nil, 1)
		return nil
	}
}

// pendingHandler crea un handler para estados "pending" que solo loguea.
func pendingHandler(log Logger) statusHandler {
	return func(ctx context.Context, w *WebhookProcessor, payload PSPWebhook) error {
		log.Info("webhook_processor: PSP webhook pending status, waiting for final result",
			"charge_id", payload.ChargeID,
		)
		return nil
	}
}

func logWebhookReceived(log Logger, payload PSPWebhook) {
	log.Info("webhook_processor: received PSP webhook",
		"charge_id", payload.ChargeID,
		"status", payload.Status,
		"event_id", payload.EventID,
	)
}

func logUnknownStatus(log Logger, status, chargeID string) {
	log.Error("webhook_processor: unknown PSP status",
		"status", status,
		"charge_id", chargeID,
	)
}

func (w *WebhookProcessor) getHandlerForStatus(pspStatus, chargeID string) (statusHandler, error) {
	normalized, ok := statusNormalizer[pspStatus]
	if !ok {
		logUnknownStatus(w.log, pspStatus, chargeID)
		return nil, fmt.Errorf("unknown PSP status: %s", pspStatus)
	}

	handler, ok := w.handlers[normalized]
	if !ok {
		return nil, fmt.Errorf("no handler configured for normalized status: %s", normalized)
	}

	return handler, nil
}

// normalizeStatus normaliza un estado del PSP a estado interno.
// Usa el mapa statusNormalizer para la conversión.
func normalizeStatus(pspStatus string) string {
	if normalized, ok := statusNormalizer[pspStatus]; ok {
		return normalized
	}
	return "unknown"
}
