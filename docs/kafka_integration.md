# Kafka Integration (franz-go)

Este documento complementa la sección de Kafka del `README.md` y concentra el detalle técnico de la integración.

## Runtime switch

- Default: in-memory event bus.
- Kafka real: set `KAFKA_ENABLED=true`.

## Producer contract

Application layer publishes through existing ports (`PaymentCommandPublisher`, `WalletCommandPublisher`, etc). Kafka details stay in infra adapter:

- Adapter: `internal/infra/eventbus/kafka/producer.go`
- API: `Publish(ctx, message.Message) error`
- Record fields:
  - `Topic`: configured topic
  - `Key`: deterministic aggregate key (`payment_id`)
  - `Headers`: metadata for routing/traceability
  - `Value`: serialized payload JSON

Headers:

- `event_type`, `event_version`
- `aggregate_id`
- `message_id`
- `correlation_id`
- `causation_id`
- `occurred_at`
- `producer`
- compatibility aliases: `type`, `version`

## Consumer contract

Adapter: `internal/infra/eventbus/kafka/consumer_adapter.go`

- Uses real consumer groups (`kgo.ConsumerGroup`).
- Manual commit only (`kgo.DisableAutoCommit`).
- Commit rules:
  - handler success (`nil`) => commit offset
  - handler error => no commit

## Handler registration and dispatch

Registry file: `internal/infra/eventbus/kafka/registry.go`

Handlers are registered by tuple:

- `consumer_group`
- `topic`
- `event_type`

Dispatch resolution:

1. exact `topic + event_type`
2. fallback to `topic + ""` (topic default handler)

`event_type` is resolved from Kafka headers (`event_type` or `type`), with payload fallback via envelope `type`.

## Context propagation

Consumer adapter stores record metadata into context headers before calling handlers:

- `consumer_group`, `topic`, `partition`, `offset`, `key`
- all broker headers (`message_id`, `correlation_id`, etc.)

This keeps business/usecase code broker-agnostic.

## Idempotency strategy

Current strategy in the repo remains:

- primary key: `message_id + consumer_group` (`ProcessedStore`).

Extension point:

- when `message_id` is missing, adapter already propagates `topic/partition/offset` in context to support alternative dedup key policy without coupling usecases to Kafka client types.

Tradeoffs:

- `message_id` strategy supports retries/replays across partitions and cluster events if producer keeps stable ids.
- `topic/partition/offset` is strong for log position uniqueness but is less portable across topic replay/copy scenarios.
