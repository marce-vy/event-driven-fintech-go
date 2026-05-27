package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"

	ucgateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
)

// webhookProcessor define la interfaz para procesar webhooks del PSP.
// Permite testear el handler HTTP sin depender de la implementación concreta.
type webhookProcessor interface {
	HandlePSPWebhook(ctx context.Context, payload ucgateway.PSPWebhook) error
}

// WebhookValidator valida la autenticidad de webhooks del PSP.
// Implementaciones viven en infra/gateway/.
type WebhookValidator interface {
	// ValidateSignature verifica que el webhook proviene del PSP.
	// payload: cuerpo del webhook en bytes
	// signature: firma criptográfica (ej: HMAC-SHA256 en base64)
	// timestamp: timestamp del evento (para prevenir replays)
	ValidateSignature(payload []byte, signature string, timestamp string) error
}

// WebhookHandler maneja webhooks del PSP externo.
type WebhookHandler struct {
	processor webhookProcessor
	validator WebhookValidator
	log       ucgateway.Logger
}

func NewWebhookHandler(
	processor webhookProcessor,
	validator WebhookValidator,
	log ucgateway.Logger,
) *WebhookHandler {
	return &WebhookHandler{
		processor: processor,
		validator: validator,
		log:       log,
	}
}

// HandlePSPWebhook procesa webhooks del PSP.
// Endpoint: POST /gateway/webhook
func (h *WebhookHandler) HandlePSPWebhook(w http.ResponseWriter, r *http.Request) {
	// Leer el body del webhook
	body, err := io.ReadAll(r.Body)
	if err != nil {
		h.log.Error("webhook: failed to read body", "error", err.Error())
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}

	defer r.Body.Close()

	// Obtener la firma del header (convención común de PSPs)
	signature := r.Header.Get("X-PSP-Signature")
	timestamp := r.Header.Get("X-PSP-Timestamp")

	// Validar firma del webhook
	if err := h.validator.ValidateSignature(body, signature, timestamp); err != nil {
		h.log.Error("webhook: invalid signature",
			"error", err.Error(),
			"remote_addr", r.RemoteAddr,
		)
		// Respondemos 200 para evitar reintentos del PSP
		// pero logueamos el intento de fraude
		w.WriteHeader(http.StatusOK)
		return
	}

	// Parsear payload del PSP
	var payload ucgateway.PSPWebhook
	if err := json.Unmarshal(body, &payload); err != nil {
		h.log.Error("webhook: invalid JSON payload", "error", err.Error())
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	payload.Signature = signature
	if payload.Timestamp == "" {
		payload.Timestamp = timestamp
	}

	// Delegar al Gateway Adapter
	if err := h.processor.HandlePSPWebhook(r.Context(), payload); err != nil {
		h.log.Error("webhook: processing failed",
			"error", err.Error(),
			"charge_id", payload.ChargeID,
			"event_id", payload.EventID,
		)
		// Aún así respondemos 200 OK para evitar reintentos infinitos
		// El error ya está logueado para investigación
	}

	// Responder 200 OK inmediatamente al PSP
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}
