package gateway

import (
	"context"
	"errors"
	"time"

	ucgateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
)

// FakePSP es un cliente PSP simulado para desarrollo/tests.
// Simula el comportamiento de un PSP real que responde 202 Accepted con charge_id.
type FakePSP struct {
	Latency time.Duration // latencia simulada para testing
}

func NewFakePSP() *FakePSP {
	return &FakePSP{}
}

// CreateCharge simula POST /charges del PSP externo.
// Retorna 202 Accepted con un charge_id determinístico.
func (f *FakePSP) CreateCharge(ctx context.Context, req ucgateway.ChargeRequest) (*ucgateway.ChargeResult, error) {
	// Validaciones básicas
	if req.Amount <= 0 {
		return nil, errtax.Poison(errors.New("invalid amount: must be positive"))
	}
	if req.PaymentID == "" {
		return nil, errtax.Poison(errors.New("invalid request: payment_id required"))
	}
	if err := ctx.Err(); err != nil {
		return nil, errtax.Retryable(err)
	}

	// Simular latencia de red si está configurada
	if f.Latency > 0 {
		t := time.NewTimer(f.Latency)
		select {
		case <-ctx.Done():
			t.Stop()
			return nil, errtax.Retryable(ctx.Err())
		case <-t.C:
		}
	}

	// Simular respuesta del PSP: 202 Accepted con charge_id determinístico
	// En un PSP real, el charge_id sería generado por el PSP.
	// Para el fake, lo hacemos determinístico para facilitar tests.
	result := &ucgateway.ChargeResult{
		ChargeID: "ch_fake_" + req.PaymentID,
		Status:   "pending", // El PSP procesa de forma asíncrona
	}

	return result, nil
}
