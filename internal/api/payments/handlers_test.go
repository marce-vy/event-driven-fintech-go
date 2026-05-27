package payments

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	ucpay "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
)

// mockPaymentService simula el servicio para tests del handler
type mockPaymentService struct {
	getPaymentFunc func(ctx context.Context, id domain.PaymentID) (*domain.Payment, error)
}

func (m *mockPaymentService) GetPayment(ctx context.Context, id domain.PaymentID) (*domain.Payment, error) {
	if m.getPaymentFunc != nil {
		return m.getPaymentFunc(ctx, id)
	}
	return nil, fmt.Errorf("payment not found: %s", id)
}

func (m *mockPaymentService) RequestPayment(ctx context.Context, in ucpay.RequestPaymentInput) (domain.PaymentID, error) {
	return "", nil
}

func TestGetPayment_HappyPath(t *testing.T) {
	// Arrange
	mockSvc := &mockPaymentService{
		getPaymentFunc: func(ctx context.Context, id domain.PaymentID) (*domain.Payment, error) {
			return &domain.Payment{
				ID:              "pay123",
				UserID:          "user123",
				WalletID:        "wallet123",
				ServiceID:       "svc-abc",
				AmountMinor:     15000,
				Currency:        "MXN",
				Status:          domain.PaymentStatusSucceeded,
				GatewayStatus:   domain.GatewaySucceeded,
				GatewayChargeID: "ch_fake_pay123",
				CreatedAt:       time.Now(),
				UpdatedAt:       time.Now(),
			}, nil
		},
	}

	handlers := &Handlers{svc: mockSvc}

	req := httptest.NewRequest("GET", "/payments/pay123", nil)
	req.SetPathValue("id", "pay123")
	rec := httptest.NewRecorder()

	// Act
	handlers.GetPayment(rec, req)

	// Assert
	if rec.Code != http.StatusOK {
		t.Errorf("expected status 200, got: %d", rec.Code)
	}

	var resp map[string]interface{}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("failed to unmarshal response: %v", err)
	}

	if resp["payment_id"] != "pay123" {
		t.Errorf("expected payment_id 'pay123', got: %v", resp["payment_id"])
	}
	if resp["status"] != "SUCCEEDED" {
		t.Errorf("expected status 'SUCCEEDED', got: %v", resp["status"])
	}
	if resp["amount_minor"].(float64) != 15000 {
		t.Errorf("expected amount_minor 15000, got: %v", resp["amount_minor"])
	}
	if resp["gateway_charge_id"] != "ch_fake_pay123" {
		t.Errorf("expected gateway_charge_id 'ch_fake_pay123', got: %v", resp["gateway_charge_id"])
	}
}

func TestGetPayment_NotFound(t *testing.T) {
	// Arrange
	mockSvc := &mockPaymentService{
		getPaymentFunc: func(ctx context.Context, id domain.PaymentID) (*domain.Payment, error) {
			return nil, fmt.Errorf("payment not found: %s", id)
		},
	}

	handlers := &Handlers{svc: mockSvc}

	req := httptest.NewRequest("GET", "/payments/nonexistent", nil)
	req.SetPathValue("id", "nonexistent")
	rec := httptest.NewRecorder()

	// Act
	handlers.GetPayment(rec, req)

	// Assert
	if rec.Code != http.StatusNotFound {
		t.Errorf("expected status 404, got: %d", rec.Code)
	}
}

func TestGetPayment_MissingID(t *testing.T) {
	// Arrange
	mockSvc := &mockPaymentService{}
	handlers := &Handlers{svc: mockSvc}

	req := httptest.NewRequest("GET", "/payments/", nil)
	// No se setea PathValue("id")
	rec := httptest.NewRecorder()

	// Act
	handlers.GetPayment(rec, req)

	// Assert
	if rec.Code != http.StatusBadRequest {
		t.Errorf("expected status 400, got: %d", rec.Code)
	}
}

func TestGetPayment_PendingStatus(t *testing.T) {
	// Arrange
	mockSvc := &mockPaymentService{
		getPaymentFunc: func(ctx context.Context, id domain.PaymentID) (*domain.Payment, error) {
			return &domain.Payment{
				ID:          "pay456",
				UserID:      "user456",
				WalletID:    "wallet456",
				AmountMinor: 10000,
				Currency:    "MXN",
				Status:      domain.PaymentStatusPending,
				CreatedAt:   time.Now(),
				UpdatedAt:   time.Now(),
			}, nil
		},
	}

	handlers := &Handlers{svc: mockSvc}

	req := httptest.NewRequest("GET", "/payments/pay456", nil)
	req.SetPathValue("id", "pay456")
	rec := httptest.NewRecorder()

	// Act
	handlers.GetPayment(rec, req)

	// Assert
	if rec.Code != http.StatusOK {
		t.Errorf("expected status 200, got: %d", rec.Code)
	}

	var resp map[string]interface{}
	json.Unmarshal(rec.Body.Bytes(), &resp)

	if resp["status"] != "PENDING" {
		t.Errorf("expected status 'PENDING', got: %v", resp["status"])
	}
}

func TestGetPayment_ChargingStatus(t *testing.T) {
	// Arrange
	mockSvc := &mockPaymentService{
		getPaymentFunc: func(ctx context.Context, id domain.PaymentID) (*domain.Payment, error) {
			return &domain.Payment{
				ID:            "pay789",
				WalletID:      "wallet789",
				AmountMinor:   20000,
				Currency:      "MXN",
				Status:        domain.PaymentStatusCharging,
				GatewayStatus: domain.GatewayPending,
				CreatedAt:     time.Now(),
				UpdatedAt:     time.Now(),
			}, nil
		},
	}

	handlers := &Handlers{svc: mockSvc}

	req := httptest.NewRequest("GET", "/payments/pay789", nil)
	req.SetPathValue("id", "pay789")
	rec := httptest.NewRecorder()

	// Act
	handlers.GetPayment(rec, req)

	// Assert
	if rec.Code != http.StatusOK {
		t.Errorf("expected status 200, got: %d", rec.Code)
	}

	var resp map[string]interface{}
	json.Unmarshal(rec.Body.Bytes(), &resp)

	if resp["status"] != "CHARGING" {
		t.Errorf("expected status 'CHARGING', got: %v", resp["status"])
	}
	if resp["gateway_status"] != "PENDING" {
		t.Errorf("expected gateway_status 'PENDING', got: %v", resp["gateway_status"])
	}
}
