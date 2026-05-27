# Consumer Idempotency

El proyecto implementa deduplicación del lado consumidor para evitar reprocesar mensajes cuando el delivery es at-least-once.

## Objetivo

Sin una capa de idempotencia, un mismo mensaje podría generar efectos duplicados como:

- débito repetido de wallet;
- reprocesamiento de transiciones del pago;
- reintentos duplicados hacia gateway.

## Estrategia actual

La deduplicación usa la clave:

```text
consumer_group + message_id
```

Cada consumer consulta un `ProcessedStore` antes de ejecutar lógica de negocio. Si el mensaje ya fue visto para ese consumer group, el handler lo ignora.

La implementación actual es `in-memory` y usa TTL para expirar entradas antiguas.

Archivo principal:

- [internal/infra/idempotency/processed_store.go](../internal/infra/idempotency/processed_store.go)

Interfaz:

```go
type ProcessedStore interface {
	MarkIfNew(ctx context.Context, consumerGroup, messageID string, ttl time.Duration) (bool, error)
}
```

Semántica:

- `true`: el mensaje es nuevo y debe procesarse;
- `false`: el mensaje ya fue procesado y debe ignorarse;
- `error`: falló la verificación y el handler decide cómo tratar ese caso.

## Consumer Groups

La estrategia depende de consumer groups explícitos por flujo:

| Consumer group | Uso |
| --- | --- |
| `payments-cg` | `PaymentRequested` |
| `payments-cg-wallet` | eventos de wallet consumidos por Payments |
| `wallet-cg` | `WalletDebitRequested` |
| `gateway-cg` | `GatewayChargeRequested` |
| `gateway-cg-events` | eventos del gateway consumidos por Gateway |

Esto permite que el mismo `message_id` pueda procesarse en flujos distintos sin colisionar entre bounded contexts o entre commands y events.

## Dónde se aplica

Consumers:

- [internal/payments/messaging/consumer.go](../internal/payments/messaging/consumer.go)
- [internal/wallet/messaging/consumer.go](../internal/wallet/messaging/consumer.go)
- [internal/gateway/messaging/consumer.go](../internal/gateway/messaging/consumer.go)

Wiring:

- [internal/app/wiring.go](../internal/app/wiring.go)

Los mensajes incluyen `message_id` en contratos y headers para que la deduplicación no dependa del broker concreto.

## Límites de la implementación

La solución actual es suficiente para entornos simples o single-instance, pero tiene límites claros:

- el store se pierde al reiniciar el proceso;
- no coordina deduplicación entre múltiples instancias;
- la ventana de protección depende del TTL configurado.

Para despliegues distribuidos, el siguiente paso natural es reemplazar el backend `in-memory` por uno persistente como Redis o base de datos, manteniendo la misma interfaz.
