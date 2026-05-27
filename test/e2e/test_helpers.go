package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/marce-vy/event-driven-fintech-go/internal/app"
	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
	"github.com/marce-vy/event-driven-fintech-go/internal/infra/db/pg"
)

// Constantes para valores de test (evita números mágicos)
const (
	testAmountMXN1000 = 100000 // $1000.00 MXN
	testAmountMXN500  = 50000  // $500.00 MXN
	testAmountMXN100  = 10000  // $100.00 MXN
	testAmountMXN600  = 60000  // $600.00 MXN

	testCurrencyMXN = "MXN"
)

// testEnvironment encapsula todos los componentes necesarios para un test E2E.
type testEnvironment struct {
	App    *app.App
	Server *httptest.Server
	exec   *fakeExecutor
}

// Cleanup cierra el servidor de test.
func (e *testEnvironment) Cleanup() {
	if e.Server != nil {
		e.Server.Close()
	}
}

// setupTestEnvironment crea y configura todos los servicios para un test E2E.
func setupTestEnvironment(t *testing.T) *testEnvironment {
	t.Helper()

	fexec := newFakeExecutor()
	fakeTx := &fakeTxStarter{}

	payRepo := pg.NewPaymentsRepository(fexec, fakeTx)
	walletRepo := pg.NewWalletRepository(fexec, fakeTx)

	application := app.NewAppWithRepos(payRepo, walletRepo, nil)
	application.StartSubscriptions(context.Background())

	// Crear servidor HTTP de test sobre IPv4 para evitar problemas con binds IPv6
	// en entornos restringidos.
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to create test listener: %v", err)
	}

	server := httptest.NewUnstartedServer(application.Router())
	server.Listener = listener
	server.Start()

	return &testEnvironment{
		App:    application,
		Server: server,
		exec:   fexec,
	}
}

// WalletBuilder facilita la creación de wallets de test con defaults razonables.
type WalletBuilder struct {
	id           domain.WalletID
	userID       string
	currency     string
	balanceMinor int64
	status       domain.WalletStatus
}

// NewWalletBuilder crea un builder con valores por defecto.
func NewWalletBuilder() *WalletBuilder {
	return &WalletBuilder{
		id:           "wallet-default",
		userID:       "user-default",
		currency:     testCurrencyMXN,
		balanceMinor: testAmountMXN1000,
		status:       domain.WalletStatusActive,
	}
}

func (b *WalletBuilder) WithID(id string) *WalletBuilder {
	b.id = domain.WalletID(id)
	return b
}

func (b *WalletBuilder) WithUserID(userID string) *WalletBuilder {
	b.userID = userID
	return b
}

func (b *WalletBuilder) WithBalance(amountMinor int64) *WalletBuilder {
	b.balanceMinor = amountMinor
	return b
}

func (b *WalletBuilder) Build() *domain.Wallet {
	return &domain.Wallet{
		ID:           b.id,
		UserID:       b.userID,
		Currency:     b.currency,
		BalanceMinor: b.balanceMinor,
		Status:       b.status,
	}
}

func (e *testEnvironment) SeedWallet(w *domain.Wallet) {
	e.exec.seedWallet(w)
}

// PaymentRequest encapsula los datos de un request de pago.
type PaymentRequest struct {
	UserID      string `json:"user_id"`
	WalletID    string `json:"wallet_id"`
	ServiceID   string `json:"service_id"`
	AmountMinor int64  `json:"amount_minor"`
	Currency    string `json:"currency"`
}

// NewPaymentRequest crea un request de pago con valores por defecto.
func NewPaymentRequest(walletID string, amountMinor int64) PaymentRequest {
	return PaymentRequest{
		UserID:      "user-test",
		WalletID:    walletID,
		ServiceID:   "service-test",
		AmountMinor: amountMinor,
		Currency:    testCurrencyMXN,
	}
}

// postPayment hace POST /payments y retorna el payment_id.
func postPayment(t *testing.T, server *httptest.Server, req PaymentRequest) string {
	t.Helper()

	body, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal request failed: %v", err)
	}

	resp, err := http.Post(server.URL+"/payments", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /payments failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d", resp.StatusCode)
	}

	var createResp struct {
		PaymentID string `json:"payment_id"`
		Status    string `json:"status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&createResp); err != nil {
		t.Fatalf("decode response failed: %v", err)
	}

	if createResp.PaymentID == "" {
		t.Fatal("payment_id is empty")
	}

	return createResp.PaymentID
}

// PaymentResponse encapsula la respuesta de GET /payments/{id}.
type PaymentResponse struct {
	PaymentID       string `json:"payment_id"`
	UserID          string `json:"user_id"`
	WalletID        string `json:"wallet_id"`
	ServiceID       string `json:"service_id"`
	AmountMinor     int64  `json:"amount_minor"`
	Currency        string `json:"currency"`
	Status          string `json:"status"`
	GatewayStatus   string `json:"gateway_status"`
	GatewayChargeID string `json:"gateway_charge_id"`
	FailureReason   string `json:"failure_reason"`
}

// getPayment hace GET /payments/{id} y retorna el payment.
func getPayment(t *testing.T, server *httptest.Server, paymentID string) PaymentResponse {
	t.Helper()

	resp, err := http.Get(server.URL + "/payments/" + paymentID)
	if err != nil {
		t.Fatalf("GET /payments/%s failed: %v", paymentID, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}

	var payment PaymentResponse
	if err := json.NewDecoder(resp.Body).Decode(&payment); err != nil {
		t.Fatalf("decode payment failed: %v", err)
	}

	return payment
}

// assertPaymentSucceeded verifica que un payment esté en estado SUCCEEDED.
func assertPaymentSucceeded(t *testing.T, payment PaymentResponse, expectedAmount int64) {
	t.Helper()

	if payment.Status != "SUCCEEDED" {
		t.Errorf("expected status SUCCEEDED, got %s", payment.Status)
	}
	if payment.GatewayStatus != "SUCCEEDED" {
		t.Errorf("expected gateway_status SUCCEEDED, got %s", payment.GatewayStatus)
	}
	if payment.GatewayChargeID == "" {
		t.Error("gateway_charge_id should not be empty")
	}
	if payment.AmountMinor != expectedAmount {
		t.Errorf("expected amount %d, got %d", expectedAmount, payment.AmountMinor)
	}
	if payment.FailureReason != "" {
		t.Errorf("expected no failure_reason, got %s", payment.FailureReason)
	}
}

// assertPaymentFailed verifica que un payment esté en estado FAILED.
func assertPaymentFailed(t *testing.T, payment PaymentResponse) {
	t.Helper()

	if payment.Status != "FAILED" {
		t.Errorf("expected status FAILED, got %s", payment.Status)
	}
	if payment.FailureReason == "" {
		t.Error("failure_reason should not be empty")
	}
}

// assertWalletBalance verifica el saldo de una wallet.
func assertWalletBalance(t *testing.T, env *testEnvironment, walletID domain.WalletID, expectedBalance int64) {
	t.Helper()

	wallet, err := env.App.WalletRepo().GetForUpdate(context.Background(), walletID)
	if err != nil {
		t.Fatalf("failed to get wallet: %v", err)
	}
	if wallet.BalanceMinor != expectedBalance {
		t.Errorf("expected wallet balance %d, got %d", expectedBalance, wallet.BalanceMinor)
	}
}
