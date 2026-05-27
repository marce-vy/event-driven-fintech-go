package app

import (
	"context"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/api"
	transportgateway "github.com/marce-vy/event-driven-fintech-go/internal/api/gateway"
	"github.com/marce-vy/event-driven-fintech-go/internal/config"
	ucgateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
	inmemorydb "github.com/marce-vy/event-driven-fintech-go/internal/infra/db/inmemory"
	"github.com/marce-vy/event-driven-fintech-go/internal/infra/db/pg"
	"github.com/marce-vy/event-driven-fintech-go/internal/infra/eventbus/inmemory"
	kafkaadapter "github.com/marce-vy/event-driven-fintech-go/internal/infra/eventbus/kafka"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
	ucpay "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
	ucwallet "github.com/marce-vy/event-driven-fintech-go/internal/wallet/usecase"
)

// walletRepository exposes the wallet ports plus seeding helper used in tests.
type walletRepository interface {
	ucwallet.WalletStore
	ucwallet.MovementWriter
	ucwallet.TxManager
}

// paymentRepository exposes the payment ports plus transaction support needed
// by application wiring.
type paymentRepository interface {
	ucpay.Repository
	ucpay.TxManager
}

// AppOption permite configurar la App sin mutaciones post-construcción.
type AppOption func(*App)

// WithCloseFn registra un cierre de recursos externos (ej: DB).
func WithCloseFn(fn func() error) AppOption {
	return func(a *App) {
		a.closeFn = fn
	}
}

// WithKafkaConfig enables Kafka runtime when cfg.Enabled is true.
func WithKafkaConfig(cfg config.KafkaConfig) AppOption {
	return func(a *App) {
		if cfg.Enabled {
			a.kafkaConfig = &cfg
		}
	}
}

// App encapsula todos los componentes de la aplicación y su ciclo de vida.
type App struct {
	router http.Handler
	Bus    *inmemory.Bus

	// Servicios de dominio
	PaymentService *ucpay.Payments
	WalletService  *ucwallet.WalletService
	GatewayAdapter *ucgateway.Gateway

	// Handlers HTTP
	WebhookHandler *transportgateway.WebhookHandler

	// Repositorios (expuestos para tests E2E)
	paymentRepo paymentRepository
	walletRepo  walletRepository

	// Idempotency store for consumer message deduplication
	ProcessedStore interface {
		MarkIfNew(ctx context.Context, consumerGroup, messageID string, ttl time.Duration) (bool, error)
	}

	messagePublisher interface {
		Publish(ctx context.Context, msg message.Message) error
	}
	kafkaProducer *kafkaadapter.Producer
	kafkaConfig   *config.KafkaConfig

	// Adapter de consumo (infra) para suscripciones
	consumerAdapter interface {
		Run(ctx context.Context) error
		Shutdown(ctx context.Context) error
	}
	// flag to avoid double subscription
	subscriptionsStarted bool

	// Servidor HTTP
	server *http.Server

	// Cierre de recursos externos (ej: DB)
	closeFn func() error

	initErr error
}

// NewApp crea una nueva instancia de la aplicación con todas sus dependencias.
func NewApp() *App {
	return NewAppWithRepos(
		pg.NewPaymentsRepository(pg.NewNoopQueryExecutor(), pg.NewNoopTxStarter()),
		pg.NewWalletRepository(pg.NewNoopQueryExecutor(), pg.NewNoopTxStarter()),
		nil,
	)
}

// NewInMemoryApp crea una aplicación con todas las dependencias en memoria.
// Ideal para tests E2E y desarrollo local.
func NewInMemoryApp() *App {
	return NewAppWithRepos(
		inmemorydb.NewPaymentsRepository(),
		inmemorydb.NewWalletRepository(),
		inmemory.NewBus(),
	)
}

// NewAppWithRepos allows constructing an App with custom repositories and bus (useful for tests).
// If bus is nil, it defaults to an in-memory bus.
func NewAppWithRepos(payRepo paymentRepository, walletRepo walletRepository, bus *inmemory.Bus, opts ...AppOption) *App {
	if bus == nil {
		bus = inmemory.NewBus()
	}
	app := &App{
		paymentRepo: payRepo,
		walletRepo:  walletRepo,
		Bus:         bus,
	}

	for _, opt := range opts {
		opt(app)
	}

	app.wireDependencies()
	app.router = api.NewRouter(app.PaymentService, app.WebhookHandler)

	return app
}

// Router retorna el http.Handler de la aplicación.
// Útil para tests que necesitan crear un httptest.Server.
func (a *App) Router() http.Handler {
	return a.router
}

// PaymentRepo retorna el repositorio de pagos.
// Expuesto para tests E2E que necesitan verificar estado o hacer seed de datos.
func (a *App) PaymentRepo() ucpay.Repository {
	return a.paymentRepo
}

// WalletRepo retorna el repositorio de wallets.
// Expuesto para tests E2E que necesitan hacer seed de wallets o verificar saldos.
func (a *App) WalletRepo() walletRepository {
	return a.walletRepo
}

// Run inicia el servidor HTTP, maneja señales, y limpia todos los recursos de la aplicación.
func (a *App) Run() error {
	if a.initErr != nil {
		return a.initErr
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Crear suscripciones con el contexto raíz cancelable por señal
	a.StartSubscriptions(ctx)

	a.server = &http.Server{
		Addr:              ":8080",
		Handler:           a.router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		log.Printf("http server listening on %s", a.server.Addr)
		if err := a.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			select {
			case errCh <- err:
			default:
			}
		}
	}()

	select {
	case <-ctx.Done():
	case err := <-errCh:
		if err != nil {
			log.Printf("server error: %v", err)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	return a.Shutdown(shutdownCtx)
}

// Shutdown cierra todas las suscripciones y recursos de la aplicación.
// Espera a que todos los handlers en vuelo terminen antes de retornar.
// Garantiza que los offsets se commitean solo después de completarse.
func (a *App) Shutdown(ctx context.Context) error {
	if a.server != nil {
		log.Println("shutting down http server...")
		if err := a.server.Shutdown(ctx); err != nil {
			return err
		}
	}

	if a.consumerAdapter != nil {
		if err := a.consumerAdapter.Shutdown(ctx); err != nil {
			return err
		}
	}

	if a.kafkaProducer != nil {
		a.kafkaProducer.Close()
	}

	// Cerrar event bus si soporta Close (noop en memoria, hook para Kafka)
	if a.Bus != nil {
		_ = a.Bus.Close()
	}

	if a.closeFn != nil {
		if err := a.closeFn(); err != nil {
			return err
		}
	}

	return nil
}
