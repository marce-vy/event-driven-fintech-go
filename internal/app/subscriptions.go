package app

import (
	"context"
	"log"
	"time"

	gatewaymsg "github.com/marce-vy/event-driven-fintech-go/internal/gateway/messaging"
	kafkaadapter "github.com/marce-vy/event-driven-fintech-go/internal/infra/eventbus/kafka"
	infraadapter "github.com/marce-vy/event-driven-fintech-go/internal/infra/eventbus/messaging"
	paymentsmsg "github.com/marce-vy/event-driven-fintech-go/internal/payments/messaging"
	walletmsg "github.com/marce-vy/event-driven-fintech-go/internal/wallet/messaging"
)

// StartSubscriptions configura todas las suscripciones de eventos necesarias para la saga.
// Idempotente: solo realiza el wiring la primera vez.
func (a *App) StartSubscriptions(ctx context.Context) {
	if a.subscriptionsStarted {
		return
	}

	if a.kafkaConfig != nil {
		a.startKafkaSubscriptions(ctx)
		a.subscriptionsStarted = true
		return
	}

	a.startInMemorySubscriptions(ctx)
	a.subscriptionsStarted = true
}

func (a *App) startInMemorySubscriptions(ctx context.Context) {
	topics := a.messagingTopics()
	_, paymentCommandsHandler := paymentsmsg.Register(a.PaymentService, a.ProcessedStore)
	_, walletCommandsHandler := walletmsg.Register(a.WalletService, a.ProcessedStore)
	_, walletEventsHandler := paymentsmsg.RegisterWalletEvents(a.PaymentService, a.ProcessedStore)
	_, gatewayCommandsHandler := gatewaymsg.RegisterCommands(a.GatewayAdapter, a.ProcessedStore)
	_, gatewayEventsHandler := gatewaymsg.RegisterEvents(a.PaymentService, a.ProcessedStore)

	specs := []infraadapter.HandlerSpec{
		{
			Name:          "PaymentCommands",
			Topic:         topics.PaymentsCommands,
			ConsumerGroup: paymentsmsg.ConsumerGroupPayments,
			Handler:       paymentCommandsHandler,
		},
		{
			Name:          "WalletCommands",
			Topic:         topics.WalletCommands,
			ConsumerGroup: walletmsg.ConsumerGroupWallet,
			Handler:       walletCommandsHandler,
		},
		{
			Name:          "WalletEvents",
			Topic:         topics.WalletEvents,
			ConsumerGroup: paymentsmsg.ConsumerGroupWalletEvents,
			Handler:       walletEventsHandler,
		},
		{
			Name:          "GatewayCommands",
			Topic:         topics.GatewayCommands,
			ConsumerGroup: gatewaymsg.ConsumerGroupGatewayCommands,
			Handler:       gatewayCommandsHandler,
		},
		{
			Name:          "GatewayEvents",
			Topic:         topics.GatewayEvents,
			ConsumerGroup: gatewaymsg.ConsumerGroupGatewayEvents,
			Handler:       gatewayEventsHandler,
		},
	}

	a.consumerAdapter = infraadapter.NewConsumerAdapter(
		a.Bus,
		specs,
		10*time.Second,
		log.Default(),
		nil,
	)

	if err := a.consumerAdapter.Run(ctx); err != nil {
		log.Fatalf("subscribe consumers: %v", err)
	}
}

func (a *App) startKafkaSubscriptions(ctx context.Context) {
	kcfg := a.kafkaConfig
	topics := a.messagingTopics()
	_, paymentCommandsHandler := paymentsmsg.Register(a.PaymentService, a.ProcessedStore)
	_, walletCommandsHandler := walletmsg.Register(a.WalletService, a.ProcessedStore)
	_, walletEventsHandler := paymentsmsg.RegisterWalletEvents(a.PaymentService, a.ProcessedStore)
	_, gatewayCommandsHandler := gatewaymsg.RegisterCommands(a.GatewayAdapter, a.ProcessedStore)
	_, gatewayEventsHandler := gatewaymsg.RegisterEvents(a.PaymentService, a.ProcessedStore)

	specs := []kafkaadapter.HandlerSpec{
		{
			Name:          "PaymentRequested",
			Topic:         topics.PaymentsCommands,
			EventType:     paymentsmsg.TypePaymentRequested,
			ConsumerGroup: kcfg.Groups.PaymentsCommands,
			Handler:       paymentCommandsHandler,
		},
		{
			Name:          "WalletDebitRequested",
			Topic:         topics.WalletCommands,
			EventType:     walletmsg.TypeWalletDebitRequested,
			ConsumerGroup: kcfg.Groups.WalletCommands,
			Handler:       walletCommandsHandler,
		},
		{
			Name:          "WalletDebited",
			Topic:         topics.WalletEvents,
			EventType:     walletmsg.TypeWalletDebited,
			ConsumerGroup: kcfg.Groups.PaymentsWalletEvents,
			Handler:       walletEventsHandler,
		},
		{
			Name:          "WalletDebitRejected",
			Topic:         topics.WalletEvents,
			EventType:     walletmsg.TypeWalletDebitRejected,
			ConsumerGroup: kcfg.Groups.PaymentsWalletEvents,
			Handler:       walletEventsHandler,
		},
		{
			Name:          "GatewayChargeRequested",
			Topic:         topics.GatewayCommands,
			EventType:     gatewaymsg.TypeGatewayChargeRequested,
			ConsumerGroup: kcfg.Groups.GatewayCommands,
			Handler:       gatewayCommandsHandler,
		},
		{
			Name:          "GatewayChargeSucceeded",
			Topic:         topics.GatewayEvents,
			EventType:     gatewaymsg.TypeGatewayChargeSucceeded,
			ConsumerGroup: kcfg.Groups.PaymentsGatewayEvents,
			Handler:       gatewayEventsHandler,
		},
		{
			Name:          "GatewayChargeFailed",
			Topic:         topics.GatewayEvents,
			EventType:     gatewaymsg.TypeGatewayChargeFailed,
			ConsumerGroup: kcfg.Groups.PaymentsGatewayEvents,
			Handler:       gatewayEventsHandler,
		},
	}

	adapter, err := kafkaadapter.NewConsumerAdapter(kafkaadapter.ConsumerConfig{
		Brokers:       kcfg.Brokers,
		ClientID:      kcfg.ClientID,
		PollTimeout:   kcfg.PollTimeout,
		CommitTimeout: kcfg.CommitTimeout,
	}, specs, 10*time.Second, log.Default())
	if err != nil {
		log.Fatalf("subscribe kafka consumers: %v", err)
	}

	a.consumerAdapter = adapter
	if err := a.consumerAdapter.Run(ctx); err != nil {
		log.Fatalf("run kafka consumers: %v", err)
	}
}
