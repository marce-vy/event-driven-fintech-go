package api

import (
	"net/http"

	"github.com/marce-vy/event-driven-fintech-go/internal/api/gateway"
	"github.com/marce-vy/event-driven-fintech-go/internal/api/payments"
	ucpay "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
)

// NewRouter registra endpoints HTTP y devuelve un http.Handler.
// Por simplicidad se usa http.ServeMux estándar.
func NewRouter(paySvc *ucpay.Payments, webhookHandler *gateway.WebhookHandler) http.Handler {
	mux := http.NewServeMux()
	payHandlers := payments.NewHandlers(paySvc)

	// Endpoints de pagos
	mux.HandleFunc("POST /payments", payHandlers.CreatePayment)
	mux.HandleFunc("GET /payments/{id}", payHandlers.GetPayment)

	// Endpoint del webhook del PSP
	mux.HandleFunc("POST /gateway/webhook", webhookHandler.HandlePSPWebhook)

	return mux
}
