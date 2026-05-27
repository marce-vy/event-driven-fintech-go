package payments

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	ucpay "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
)

// paymentService define la interfaz que el handler necesita del servicio de pagos
type paymentService interface {
	GetPayment(ctx context.Context, id domain.PaymentID) (*domain.Payment, error)
	RequestPayment(ctx context.Context, in ucpay.RequestPaymentInput) (domain.PaymentID, error)
}

type Handlers struct {
	svc paymentService
}

func NewHandlers(svc paymentService) *Handlers {
	return &Handlers{svc: svc}
}

// CreatePayment valida input, crea el pago (status=PENDING) y retorna el id.
func (h *Handlers) CreatePayment(w http.ResponseWriter, r *http.Request) {
	var in req
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}

	id, err := h.svc.RequestPayment(r.Context(), ucpay.RequestPaymentInput{
		UserID:      in.UserID,
		WalletID:    in.WalletID,
		ServiceID:   in.ServiceID,
		AmountMinor: in.AmountMinor,
		Currency:    in.Currency,
	})

	if err != nil {
		http.Error(w, "could not create payment", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")

	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(resp{
		PaymentID: string(id),
		Status:    "PENDING",
	})
}

// GetPayment devuelve el estado de un pago por su ID.
func (h *Handlers) GetPayment(w http.ResponseWriter, r *http.Request) {

	paymentID := r.PathValue("id")
	if paymentID == "" {
		http.Error(w, "payment_id required", http.StatusBadRequest)
		return
	}

	payment, err := h.svc.GetPayment(r.Context(), domain.PaymentID(paymentID))
	if err != nil {
		if strings.Contains(err.Error(), "not found") {
			http.Error(w, "payment not found", http.StatusNotFound)
			return
		}
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	resp := buildResponse(payment)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

func buildResponse(payment *domain.Payment) response {
	return response{
		PaymentID:       string(payment.ID),
		UserID:          payment.UserID,
		WalletID:        payment.WalletID,
		ServiceID:       payment.ServiceID,
		AmountMinor:     payment.AmountMinor,
		Currency:        payment.Currency,
		Status:          string(payment.Status),
		GatewayStatus:   string(payment.GatewayStatus),
		GatewayChargeID: payment.GatewayChargeID,
		FailureReason:   payment.FailureReason,
		CreatedAt:       payment.CreatedAt.Format("2006-01-02T15:04:05Z07:00"),
		UpdatedAt:       payment.UpdatedAt.Format("2006-01-02T15:04:05Z07:00"),
	}
}
