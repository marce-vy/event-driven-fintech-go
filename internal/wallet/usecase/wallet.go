package wallet

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"

	"github.com/marce-vy/event-driven-fintech-go/internal/domain"
)

// Rejection reasons (constantes para errores de negocio)
const (
	ReasonWalletNotFound    = "WALLET_NOT_FOUND"
	ReasonWalletInactive    = "WALLET_INACTIVE"
	ReasonCurrencyMismatch  = "CURRENCY_MISMATCH"
	ReasonInvalidAmount     = "INVALID_AMOUNT"
	ReasonInsufficientFunds = "INSUFFICIENT_FUNDS"
)

var (
	errInsufficientFunds = errors.New("insufficient funds")
	errWalletInactive    = errors.New("wallet inactive")
	errCurrencyMismatch  = errors.New("currency mismatch")
	errInvalidAmount     = errors.New("invalid amount")
	ErrDuplicateMovement = errors.New("duplicate movement")

	// reasonToErrorMap mapea rejection reasons a sus errores correspondientes.
	reasonToErrorMap = map[string]error{
		ReasonWalletInactive:    errWalletInactive,
		ReasonCurrencyMismatch:  errCurrencyMismatch,
		ReasonInvalidAmount:     errInvalidAmount,
		ReasonInsufficientFunds: errInsufficientFunds,
	}
)

// WalletReader es la capacidad de leer una wallet con lock para update.
type WalletReader interface {
	GetForUpdate(ctx context.Context, id domain.WalletID) (*domain.Wallet, error)
}

// WalletUpdater es la capacidad de persistir un nuevo balance.
type WalletUpdater interface {
	UpdateBalance(ctx context.Context, id domain.WalletID, newBalanceMinor int64) error
}

// MovementWriter es la capacidad de registrar movimientos.
type MovementWriter interface {
	InsertMovement(ctx context.Context, m *domain.Movement) error
}

// WalletStore agrupa las capacidades necesarias para operar sobre wallets.
type WalletStore interface {
	WalletReader
	WalletUpdater
}

// Tx es la unidad de trabajo para agrupar repositorios dentro de una transacción.
type Tx interface {
	Wallets() WalletStore
	Movements() MovementWriter
	Outbox() OutboxWriter
}

// TxManager orquesta la ejecución de operaciones wallet dentro de una transacción.
type TxManager interface {
	Do(ctx context.Context, fn func(tx Tx) error) error
}

// DebitResult encapsula el resultado de una transacción de débito.
// Agrupa la wallet procesada y el motivo de rechazo (si aplica).
type DebitResult struct {
	Wallet          *domain.Wallet
	RejectionReason string
	IdempotentHit   bool
}

// EventPublisher es un puerto para publicar eventos de dominio del Wallet.
// ISP: Wallet solo necesita publicar sus eventos específicos.
// La implementación concreta encapsula la serialización y el topic.
type EventPublisher interface {
	PublishWalletDebited(context.Context, WalletDebited) error
	PublishWalletDebitRejected(context.Context, WalletDebitRejected) error
}

// Logger es un puerto de logging simple para usar en los bordes del sistema.
// Las implementaciones (zap, logrus, stdlib) viven en infra/observability.
type Logger interface {
	Info(msg string, kv ...any)
	Error(msg string, kv ...any)
}

// Metrics es un puerto mínimo para emitir contadores e histogramas.
type Metrics interface {
	IncCounter(name string, tags map[string]string, delta float64)
}

// WalletService maneja comandos de crédito/débito/refund de wallet.
type WalletService struct {
	txm     TxManager
	bus     EventPublisher
	log     Logger
	metrics Metrics
}

func NewWalletService(txm TxManager, bus EventPublisher, log Logger, metrics Metrics) *WalletService {
	return &WalletService{
		txm:     txm,
		bus:     bus,
		log:     log,
		metrics: metrics,
	}
}

func (s *WalletService) HandleWalletDebitRequested(ctx context.Context, cmd WalletDebitRequest) error {
	s.log.Info("wallet: processing debit request",
		"payment_id", cmd.PaymentID,
		"wallet_id", cmd.WalletID,
		"amount", cmd.AmountMinor,
		"currency", cmd.Currency,
	)

	if err := validateDebitCommand(cmd); err != nil {
		return err
	}

	if cmd.IdempotencyKey == "" {
		cmd.IdempotencyKey = cmd.PaymentID + ":" + string(domain.MovementDebit)
	}

	// Componer las operaciones que se ejecutarán en la transacción
	// TODO: Fix this, we should not use a pointer to the result
	result := &DebitResult{}

	err := s.txm.Do(ctx, func(tx Tx) error {
		wallets := tx.Wallets()
		movements := tx.Movements()

		if err := s.opGetAndValidateWallet(cmd, result)(ctx, wallets); err != nil {
			return err
		}

		if err := opRecordDebitMovement(result, cmd)(ctx, movements); err != nil {
			return err
		}

		if result.IdempotentHit {
			return nil
		}

		if err := opUpdateBalance(result, cmd)(ctx, wallets); err != nil {
			return err
		}

		eventID, err := generateID()
		if err != nil {
			return err
		}

		outboxEvent, err := NewWalletDebitedOutboxEvent(eventID, WalletDebited{
			PaymentID:   cmd.PaymentID,
			WalletID:    cmd.WalletID,
			AmountMinor: cmd.AmountMinor,
			Currency:    cmd.Currency,
		})
		if err != nil {
			return err
		}

		return tx.Outbox().CreateOutboxEvent(ctx, outboxEvent)
	})

	if err != nil {
		return s.handleDebitError(ctx, err, cmd, result.RejectionReason)
	}

	if result.IdempotentHit {
		s.log.Info("wallet: debit skipped by idempotency",
			"payment_id", cmd.PaymentID,
			"wallet_id", cmd.WalletID,
		)
		return nil
	}

	return s.publishDebitSuccess(ctx, cmd)
}

// validateDebitCommand valida los parámetros básicos del comando.
func validateDebitCommand(cmd WalletDebitRequest) error {
	if cmd.PaymentID == "" || cmd.WalletID == "" {
		return errors.New("missing payment or wallet id")
	}
	return nil
}

// validateWalletForDebit aplica las reglas de negocio para validar si se puede debitar.
// Retorna el rejection reason si hay algún problema, o "" si todo está OK.
func validateWalletForDebit(w *domain.Wallet, cmd WalletDebitRequest) string {
	if w.Status != domain.WalletStatusActive {
		return ReasonWalletInactive
	}
	if w.Currency != cmd.Currency {
		return ReasonCurrencyMismatch
	}
	if cmd.AmountMinor <= 0 {
		return ReasonInvalidAmount
	}
	if w.BalanceMinor < cmd.AmountMinor {
		return ReasonInsufficientFunds
	}
	return ""
}

// mapReasonToError convierte un rejection reason en el error correspondiente.
func mapReasonToError(reason string) error {
	if err, ok := reasonToErrorMap[reason]; ok {
		return err
	}
	return errors.New(reason)
}

// opGetAndValidateWallet crea una operación que obtiene y valida la wallet.
// Captura el resultado en el DebitResult compartido.
func (s *WalletService) opGetAndValidateWallet(cmd WalletDebitRequest, result *DebitResult) func(context.Context, WalletReader) error {
	return func(ctx context.Context, reader WalletReader) error {
		w, err := reader.GetForUpdate(ctx, cmd.WalletID)
		if err != nil {
			if strings.Contains(err.Error(), "not found") {
				result.RejectionReason = ReasonWalletNotFound
			}
			return err
		}

		if reason := validateWalletForDebit(w, cmd); reason != "" {
			result.RejectionReason = reason
			return mapReasonToError(reason)
		}

		result.Wallet = w
		return nil
	}
}

// opUpdateBalance crea una operación que actualiza el balance de la wallet.
func opUpdateBalance(result *DebitResult, cmd WalletDebitRequest) func(context.Context, WalletUpdater) error {
	return func(ctx context.Context, updater WalletUpdater) error {
		if result.Wallet == nil {
			return errors.New("wallet not loaded")
		}
		newBalance := result.Wallet.BalanceMinor - cmd.AmountMinor
		return updater.UpdateBalance(ctx, result.Wallet.ID, newBalance)
	}
}

// opRecordDebitMovement crea una operación que registra el movimiento de débito.
func opRecordDebitMovement(result *DebitResult, cmd WalletDebitRequest) func(context.Context, MovementWriter) error {
	return func(ctx context.Context, writer MovementWriter) error {
		if result.Wallet == nil {
			return errors.New("wallet not loaded")
		}

		movement, err := createDebitMovement(result.Wallet.ID, cmd)
		if err != nil {
			return err
		}

		err = writer.InsertMovement(ctx, movement)
		if errors.Is(err, ErrDuplicateMovement) {
			result.IdempotentHit = true
			return nil
		}

		return err
	}
}

// handleDebitError maneja errores de débito, loguea, emite métricas y publica evento de rechazo.
func (s *WalletService) handleDebitError(ctx context.Context, err error, cmd WalletDebitRequest, rejectionReason string) error {
	// Error de negocio: loguearlo, métrica y publicar evento
	s.log.Info("wallet: debit rejected",
		"payment_id", cmd.PaymentID,
		"wallet_id", cmd.WalletID,
		"reason", rejectionReason,
	)

	// Asegurar que tenemos un rejection reason
	if rejectionReason == "" {
		if strings.Contains(err.Error(), "not found") {
			rejectionReason = ReasonWalletNotFound
		}
	}

	// Si es un error inesperado, loguearlo y retornar sin publicar evento
	if !isBusinessError(err) {
		s.log.Error("wallet: debit failed with unexpected error",
			"payment_id", cmd.PaymentID,
			"wallet_id", cmd.WalletID,
			"error", err.Error(),
		)

		return err
	}

	evt := WalletDebitRejected{
		WalletDebited: WalletDebited{
			PaymentID:   cmd.PaymentID,
			WalletID:    cmd.WalletID,
			AmountMinor: cmd.AmountMinor,
			Currency:    cmd.Currency,
		},
		Reason: rejectionReason,
	}

	err = s.bus.PublishWalletDebitRejected(ctx, evt)
	if err != nil {
		s.metrics.IncCounter("wallet.debit.rejected", map[string]string{"reason": rejectionReason}, 1)
	}

	return err
}

// isBusinessError determina si un error es de negocio (rechazable) o técnico (inesperado).
func isBusinessError(err error) bool {
	return strings.Contains(err.Error(), "not found") ||
		errors.Is(err, errWalletInactive) ||
		errors.Is(err, errCurrencyMismatch) ||
		errors.Is(err, errInsufficientFunds) ||
		errors.Is(err, errInvalidAmount)
}

// publishDebitSuccess loguea el éxito, emite métrica y publica evento de débito exitoso.
func (s *WalletService) publishDebitSuccess(ctx context.Context, cmd WalletDebitRequest) error {
	s.log.Info("wallet: debit succeeded",
		"payment_id", cmd.PaymentID,
		"wallet_id", cmd.WalletID,
		"amount", cmd.AmountMinor,
	)

	evt := WalletDebited{
		PaymentID:   cmd.PaymentID,
		WalletID:    cmd.WalletID,
		AmountMinor: cmd.AmountMinor,
		Currency:    cmd.Currency,
	}

	err := s.bus.PublishWalletDebited(ctx, evt)
	if err != nil {
		s.metrics.IncCounter("wallet.debit.succeeded", nil, 1)
	}

	return err

}

func generateID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}

	return hex.EncodeToString(b[:]), nil
}

func buildDebitMovement(walletID domain.WalletID, cmd WalletDebitRequest, movementID string) *domain.Movement {
	return &domain.Movement{
		ID:             movementID,
		WalletID:       walletID,
		Type:           domain.MovementDebit,
		AmountMinor:    cmd.AmountMinor,
		Reason:         "PAYMENT_DEBIT",
		ReferenceType:  "PAYMENT",
		ReferenceID:    cmd.PaymentID,
		IdempotencyKey: cmd.IdempotencyKey,
	}
}

func createDebitMovement(walletID domain.WalletID, cmd WalletDebitRequest) (*domain.Movement, error) {
	movementID, err := generateID()
	if err != nil {
		return nil, err
	}
	return buildDebitMovement(walletID, cmd, movementID), nil
}
