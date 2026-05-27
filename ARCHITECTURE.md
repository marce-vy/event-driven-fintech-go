# Event-Driven Fintech Architecture

This document describes the architecture that is implemented in this repository
today, plus the explicit extension points that are intentionally left as future
work.

## System Overview

Event-Driven Fintech is a Go backend for a payment flow that coordinates:

- payment creation and state transitions
- wallet debit validation and persistence
- a fake PSP gateway adapter
- optional Kafka/Redpanda messaging
- PostgreSQL repositories and migrations
- consumer idempotency at message boundaries
- transactional outbox writes inside payment and wallet transactions

The runtime is a modular monolith with clean internal boundaries. It is designed
so messaging, persistence, and gateway adapters can be replaced without pushing
infrastructure details into domain or use case code.

## Dependency Direction

```text
domain <- usecase <- api / infra / app wiring
```

Rules:

- `internal/domain` contains payment and wallet entities, states, and domain
  values.
- `internal/*/usecase` owns business decisions and application ports.
- `internal/api` owns HTTP transport, request validation, response mapping, and
  HTTP error mapping.
- `internal/infra` owns PostgreSQL, in-memory stores, Kafka, gateway adapters,
  idempotency stores, and observability adapters.
- `internal/app` wires dependencies and owns lifecycle orchestration.

## Main Flow

1. `POST /payments` validates the HTTP request and delegates to the payment use
   case.
2. The payment use case creates a `PENDING` payment and emits a
   `PaymentRequested` command.
3. The payment consumer transitions the payment to `DEBITING` and emits a wallet
   debit request.
4. The wallet use case validates balance and records the debit transactionally.
5. Payments transition to `CHARGING` and request a gateway charge.
6. The fake PSP adapter returns a deterministic charge id using the payment id
   as the idempotency key.
7. Payments transition to `SUCCEEDED` and publish completion events.

Duplicate messages are guarded by `message_id + consumer_group` deduplication
and by state-aware transitions in the use cases.

## Runtime Modes

The default runtime uses:

- PostgreSQL for payment, wallet, movement, and outbox storage.
- In-memory event bus for local development and fast tests.
- Fake PSP adapter for deterministic gateway behavior.

Kafka mode can be enabled with `KAFKA_ENABLED=true`. Kafka adapters preserve
message topic, key, headers, and value, and consumers use manual commits.

## Persistence

Implemented PostgreSQL tables include:

- `payments`
- `wallets`
- `wallet_movements`
- `payment_outbox_events`
- `wallet_outbox_events`

Repository implementations live under `internal/infra/db/pg`. Use cases depend
on small repository interfaces, not on `database/sql`, pgx, or SQL row types.

## Transactional Outbox Status

Implemented:

- payment outbox event construction
- wallet outbox event construction
- PostgreSQL outbox tables
- transactional writes of business state and outbox rows

Not implemented yet:

- background outbox relay
- delivery lifecycle updates from pending to published or failed
- retry and dead-letter policy for outbox publication

Until the relay exists, the outbox is a persistence foundation rather than a
complete production delivery mechanism.

## HTTP Boundary

Current endpoints:

- `POST /payments`
- `GET /payments/{payment_id}`
- `POST /gateway/webhook`

Handlers stay thin: they validate input, call use cases, and map outputs or
errors to HTTP responses. Business rules remain in use case and domain packages.

## Messaging Boundary

Message contracts live near their owning domains:

- `internal/payments/messaging`
- `internal/wallet/messaging`
- `internal/gateway/messaging`
- shared envelope helpers in `internal/messaging`

Consumers classify invalid payloads as poison errors and transient failures as
retryable errors. The current Kafka adapter commits offsets only after handler
success; a full poison/DLQ strategy is still future work.

## Event Catalog

Implemented today:

- `PaymentRequested` - starts the payment flow from `payments.commands`
- `WalletDebitRequested` - asks wallet to debit funds from `wallet.commands`
- `WalletDebited` - confirms a wallet debit from `wallet.events`
- `WalletDebitRejected` - reports a wallet debit failure from `wallet.events`
- `GatewayChargeRequested` - asks the gateway to charge from `gateway.commands`
- `GatewayChargeSucceeded` - confirms a successful PSP charge from `gateway.events`
- `GatewayChargeFailed` - reports a failed PSP charge from `gateway.events`
- `PaymentCompleted` - marks a payment as finished successfully from `payments.events`
- `PaymentFailed` - marks a payment as failed from `payments.events`

Planned or intentionally left for future work:

- `GatewayChargeRetryRequested`
- `GatewayChargeTimedOut`
- `PaymentTimeoutDetected`
- `WalletCreditRequested`
- `WalletCredited`
- `RetryScheduler` / timeout coordination

## Security Notes

This repository is not production-ready. Publicly documented limitations:

- no authentication or authorization
- mock webhook signature validation
- in-memory consumer deduplication store
- fake PSP adapter
- no production observability stack

These are intentional scope boundaries for the portfolio implementation, not
recommended production defaults.

## Testing Strategy

Tests focus on observable behavior:

- use case state transitions
- repository behavior through fakes or focused DB abstractions
- messaging producers and consumers
- HTTP handlers
- end-to-end happy path through the real router and in-memory runtime

The main verification command is:

```bash
go test ./...
```

Linting should use repository-local caches in sandboxed environments:

```bash
GOCACHE="$PWD/.gocache/go-build" \
GOLANGCI_LINT_CACHE="$PWD/.gocache/golangci-lint" \
golangci-lint run ./...
```

## Future Work

- Add an outbox relay with retry and failure lifecycle.
- Add persistent idempotency storage for multi-instance deployments.
- Add authentication and authorization.
- Replace mock webhook validation with real signature verification.
- Add health/readiness endpoints.
- Add structured logging, metrics, and tracing.
- Add CI for tests, linting, Docker build, and Compose config validation.
