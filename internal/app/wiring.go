package app

import (
	"context"
	"log"

	transportgateway "github.com/marce-vy/event-driven-fintech-go/internal/api/gateway"
	gatewaymsg "github.com/marce-vy/event-driven-fintech-go/internal/gateway/messaging"
	ucgateway "github.com/marce-vy/event-driven-fintech-go/internal/gateway/usecase"
	"github.com/marce-vy/event-driven-fintech-go/internal/infra/eventbus/inmemory"
	kafkaadapter "github.com/marce-vy/event-driven-fintech-go/internal/infra/eventbus/kafka"
	infraagg "github.com/marce-vy/event-driven-fintech-go/internal/infra/eventbus/messaging"
	infragateway "github.com/marce-vy/event-driven-fintech-go/internal/infra/gateway"
	"github.com/marce-vy/event-driven-fintech-go/internal/infra/idempotency"
	"github.com/marce-vy/event-driven-fintech-go/internal/infra/observability/noop"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
	paymentsmsg "github.com/marce-vy/event-driven-fintech-go/internal/payments/messaging"
	ucpay "github.com/marce-vy/event-driven-fintech-go/internal/payments/usecase"
	walletmsg "github.com/marce-vy/event-driven-fintech-go/internal/wallet/messaging"
	ucwallet "github.com/marce-vy/event-driven-fintech-go/internal/wallet/usecase"
)

// wireDependencies construye todas las dependencias de la aplicación.
func (a *App) wireDependencies() {
	if a.paymentRepo == nil || a.walletRepo == nil {
		panic("repositories must be set before wiring")
	}
	payRepo := a.paymentRepo
	walletRepo := a.walletRepo

	// Loggers y metrics específicos para cada servicio
	payLogger := noop.NewPaymentsLogger()
	payMetrics := noop.NewPaymentsMetrics()
	walletLogger := noop.NewWalletLogger()
	walletMetrics := noop.NewWalletMetrics()
	gatewayLogger := noop.NewGatewayLogger()
	gatewayMetrics := noop.NewGatewayMetrics()

	messagePublisher, kafkaProducer, err := a.buildMessagePublisher()
	if err != nil {
		a.initErr = err
		return
	}
	a.messagePublisher = messagePublisher
	a.kafkaProducer = kafkaProducer
	topics := a.messagingTopics()

	paymentCmdPub := paymentsmsg.NewPaymentCommandPublisherWithTopic(messagePublisher, topics.PaymentsCommands)
	walletCmdPub := paymentsmsg.NewWalletCommandPublisherWithTopic(messagePublisher, topics.WalletCommands)
	gatewayCmdPub := paymentsmsg.NewGatewayCommandPublisherWithTopic(messagePublisher, topics.GatewayCommands)
	paymentEventPub := paymentsmsg.NewPaymentEventPublisherWithTopic(messagePublisher, topics.PaymentsEvents)

	// Payment Service
	a.PaymentService = ucpay.NewPaymentsService(
		payRepo,
		payRepo,
		paymentCmdPub,
		walletCmdPub,
		gatewayCmdPub,
		paymentEventPub,
		payLogger,
		payMetrics,
	)

	// Wallet Service con publisher específico de topic
	walletEventsPublisher := walletmsg.NewWalletEventPublisher(messagePublisher, topics.WalletEvents)
	a.WalletService = ucwallet.NewWalletService(
		walletRepo, // implements TxManager and Tx
		walletEventsPublisher,
		walletLogger,
		walletMetrics,
	)

	// Gateway Adapter (para llamadas salientes al PSP)
	gatewayEventsPublisher := gatewaymsg.NewGatewayEventPublisher(messagePublisher, topics.GatewayEvents)
	pspClient := infragateway.NewFakePSP()
	a.GatewayAdapter = ucgateway.NewGateway(
		pspClient,
		gatewayEventsPublisher,
		gatewayLogger,
		gatewayMetrics,
	)

	// Consumer message idempotency store (shared across all consumer groups)
	// TTL of 24 hours for processed messages (suitable for Kafka-like delivery)
	a.ProcessedStore = idempotency.NewInMemoryProcessedStore()

	// Webhook Processor (para webhooks entrantes del PSP)
	idempotencyChecker := idempotency.NewInMemoryChecker()
	webhookProcessor := ucgateway.NewDefaultWebhookProcessor(
		gatewayEventsPublisher,
		gatewayLogger,
		gatewayMetrics,
		idempotencyChecker,
	)

	// Webhook handler HTTP
	webhookValidator := infragateway.NewMockWebhookValidator()
	a.WebhookHandler = transportgateway.NewWebhookHandler(
		webhookProcessor,
		webhookValidator,
		gatewayLogger,
	)
}

type runtimeTopics struct {
	PaymentsCommands string
	PaymentsEvents   string
	WalletCommands   string
	WalletEvents     string
	GatewayCommands  string
	GatewayEvents    string
}

func (a *App) messagingTopics() runtimeTopics {
	if a.kafkaConfig == nil {
		return runtimeTopics{
			PaymentsCommands: paymentsmsg.TopicPaymentsCommands,
			PaymentsEvents:   "payments.events",
			WalletCommands:   "wallet.commands",
			WalletEvents:     paymentsmsg.TopicWalletEvents,
			GatewayCommands:  "gateway.commands",
			GatewayEvents:    "gateway.events",
		}
	}

	return runtimeTopics{
		PaymentsCommands: a.kafkaConfig.Topics.PaymentsCommands,
		PaymentsEvents:   a.kafkaConfig.Topics.PaymentsEvents,
		WalletCommands:   a.kafkaConfig.Topics.WalletCommands,
		WalletEvents:     a.kafkaConfig.Topics.WalletEvents,
		GatewayCommands:  a.kafkaConfig.Topics.GatewayCommands,
		GatewayEvents:    a.kafkaConfig.Topics.GatewayEvents,
	}
}

func (a *App) buildMessagePublisher() (interface {
	Publish(ctx context.Context, msg message.Message) error
}, *kafkaadapter.Producer, error) {
	if a.kafkaConfig == nil {
		if a.Bus == nil {
			a.Bus = inmemory.NewBus()
		}
		return infraagg.NewMessagePublisher(a.Bus), nil, nil
	}

	producer, err := kafkaadapter.NewProducer(kafkaadapter.ProducerConfig{
		Brokers:        a.kafkaConfig.Brokers,
		ClientID:       a.kafkaConfig.ClientID,
		ProducerName:   a.kafkaConfig.ProducerName,
		RequestTimeout: a.kafkaConfig.RequestTimeout,
		RetryBackoff:   a.kafkaConfig.RetryBackoff,
		MaxRetries:     a.kafkaConfig.MaxRetries,
	}, log.Default())
	if err != nil {
		return nil, nil, err
	}
	return producer, producer, nil
}
