# Event-Driven Fintech - Payments Backend

[![Go](https://github.com/marce-vy/event-driven-fintech-go/actions/workflows/go.yml/badge.svg)](https://github.com/marce-vy/event-driven-fintech-go/actions/workflows/go.yml)

Portfolio Go backend that models a payment flow across payments,
wallets, and an external payment gateway adapter.

The repository is intended to showcase senior backend engineering practices:
Clean Architecture, PostgreSQL persistence, event-driven boundaries,
idempotent message handling, graceful shutdown, Docker Compose infrastructure,
and behavior-focused tests.

## Technical Highlights

- Go 1.24 with `net/http`, `database/sql`, and small focused dependencies.
- Clean Architecture / Hexagonal Architecture boundaries.
- PostgreSQL repositories and SQL migrations.
- Event-driven payment orchestration with an in-memory bus by default.
- Optional Kafka/Redpanda runtime using `franz-go`.
- Consumer idempotency through `message_id + consumer_group` deduplication.
- Transactional outbox storage foundation for payment and wallet events.
- Graceful HTTP and consumer shutdown on `SIGINT` / `SIGTERM`.
- Unit, integration-style, and E2E tests using the Go standard `testing` package.
- Docker Compose for PostgreSQL and Redpanda.

## Architecture Overview

```text
cmd/main.go                 application entrypoint
internal/domain             domain model and states
internal/payments/usecase   payment orchestration use cases
internal/wallet/usecase     wallet debit use cases
internal/gateway/usecase    PSP gateway/webhook use cases
internal/api                HTTP handlers and router
internal/infra/db           PostgreSQL and in-memory repositories
internal/infra/eventbus     in-memory and Kafka messaging adapters
internal/infra/idempotency  in-memory idempotency helpers
migrations                  PostgreSQL schema and seed data
test/e2e                    end-to-end HTTP flow tests
```

The dependency direction is kept inward:

```text
domain <- usecase <- api / infra / app wiring
```

Handlers validate and map HTTP input, use cases own business decisions, and
infrastructure packages own database, Kafka, gateway, and adapter details.

## Main Domain Flow

1. `POST /payments` creates a `PENDING` payment.
2. A `PaymentRequested` command starts the event-driven flow.
3. Payments transition to `DEBITING` and request a wallet debit.
4. Wallet validates balance and records the debit in a transaction.
5. Payments transition to `CHARGING` and request a gateway charge.
6. The fake PSP adapter returns a deterministic charge id.
7. Payments transition to `SUCCEEDED` and emit completion events.

Duplicate messages are guarded by consumer-level deduplication and state-based
transitions. PSP calls use the payment id as an idempotency key.

## Implementation Status

Implemented:

- HTTP API for creating and reading payments.
- PostgreSQL schema, repositories, and migrations.
- In-memory repositories and event bus for fast tests.
- Optional Kafka producer/consumer wiring with manual commits.
- In-memory consumer deduplication store.
- Transactional outbox write model and PostgreSQL storage foundation.
- Graceful shutdown for HTTP server, consumers, producer, event bus, and DB.
- E2E happy-path payment flow test.

Partially implemented:

- Transactional outbox: events are written inside transaction boundaries, but a
  background outbox relay/dispatcher is not implemented yet.
- Webhook security: the handler is structured for signature validation, but the
  current validator is a mock adapter suitable for local development.

Not implemented:

- Authentication/authorization.
- Distributed persistent idempotency store.
- Real PSP integration.
- Production observability stack.

## Required Tools

- Go 1.24+
- Docker and Docker Compose
- `make`
- `psql` client for running migrations through the Makefile
- `golangci-lint` if you want to run linting locally

## Environment

Use `.env.example` as the template:

```bash
cp .env.example .env
```

Important variables:

| Variable | Purpose |
| --- | --- |
| `DB_USER` | PostgreSQL user |
| `DB_PASS` | PostgreSQL password for local development |
| `DB_HOST` | PostgreSQL host (`localhost` for host runs) |
| `DB_PORT` | PostgreSQL port |
| `DB_NAME` | PostgreSQL database name |
| `DB_SSLMODE` | PostgreSQL SSL mode |
| `KAFKA_ENABLED` | Enables Kafka runtime when `true` |
| `KAFKA_BROKERS` | Comma-separated Kafka broker list |
| `KAFKA_*` topics/groups | Runtime topic and consumer group names |

`.env` and `.env.*` are ignored. Do not commit local secrets.

## Run Locally

Start infrastructure:

```bash
docker compose up -d
```

Run migrations:

```bash
make migrate-up
```

Start the API:

```bash
go run ./cmd/main.go
```

The HTTP server listens on `:8080`.

The default app runtime uses PostgreSQL plus the in-memory event bus. To use
Kafka/Redpanda for messaging, set:

```bash
KAFKA_ENABLED=true
```

## API Examples

Create a payment using the seeded wallet:

```bash
curl -i -X POST http://localhost:8080/payments \
  -H 'Content-Type: application/json' \
  -d '{
    "user_id": "user-happy",
    "wallet_id": "wallet-happy-path",
    "service_id": "mobile-topup",
    "amount_minor": 1000,
    "currency": "MXN"
  }'
```

Read a payment:

```bash
curl -i http://localhost:8080/payments/<payment_id>
```

Webhook endpoint shape:

```bash
curl -i -X POST http://localhost:8080/gateway/webhook \
  -H 'Content-Type: application/json' \
  -H 'X-PSP-Signature: example-signature' \
  -H 'X-PSP-Timestamp: 2026-05-25T00:00:00Z' \
  -d '{
    "event_id": "evt_example",
    "charge_id": "ch_fake_example",
    "payment_id": "<payment_id>",
    "status": "succeeded"
  }'
```

## Tests and Quality Checks

Run all tests:

```bash
go test ./...
```

Run E2E tests only:

```bash
go test ./test/e2e -v
```

Run linting:

```bash
GOCACHE="$PWD/.gocache/go-build" \
GOLANGCI_LINT_CACHE="$PWD/.gocache/golangci-lint" \
golangci-lint run ./...
```

Useful Makefile targets:

```bash
make db-start
make db-create
make migrate-up
make db-reset
make run
```

`make run` uses a local Homebrew PostgreSQL service. For Docker-based local
development, prefer `docker compose up -d`, `make migrate-up`, and
`go run ./cmd/main.go`.

## Design Decisions

- `stdlib` first: HTTP routing uses `http.ServeMux`; tests use `testing`.
- Use cases depend on repository and publisher ports, not infrastructure.
- PostgreSQL details stay inside `internal/infra/db/pg`.
- Kafka is behind messaging adapters; the in-memory bus keeps tests fast.
- Consumer idempotency is explicit at the message boundary.
- Shutdown is centralized in `app.App` to keep resource lifecycle clear.
- The fake PSP is deterministic to keep tests repeatable.

## Known Limitations and Future Improvements

- Add an outbox relay that publishes pending outbox rows and updates lifecycle
  states.
- Replace in-memory deduplication with PostgreSQL or Redis for multi-instance
  deployments.
- Replace the mock webhook validator with real HMAC or public-key validation.
- Add authentication/authorization at the HTTP boundary.
- Add structured logging, metrics, tracing, and health/readiness endpoints.
- Add Docker Compose service wiring for the API container.
- Add CI workflow for tests and linting.
- Add Testcontainers-based integration tests for PostgreSQL and Kafka.

## Reference Documentation

- [Architecture](ARCHITECTURE.md)
- [Kafka integration](docs/kafka_integration.md)
- [Idempotency](docs/IDEMPOTENCY.md)
