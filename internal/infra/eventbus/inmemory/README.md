# EventBus In-Memory

## 📖 Descripción

Implementación thread-safe de un EventBus en memoria para desarrollo y testing. Ejecuta handlers de forma **síncrona**, lo que lo hace ideal para tests E2E sin necesidad de sleeps o polling.

## 🎯 Casos de Uso

### 1. Tests E2E
El uso principal es en tests end-to-end donde queremos:
- **Ejecución determinística**: no hay delays ni race conditions
- **No necesita infraestructura externa**: sin Kafka, RabbitMQ, etc.
- **Debugging fácil**: errores en handlers se propagan inmediatamente

### 2. Desarrollo Local
Para correr la aplicación sin levantar Kafka:
```bash
# main.go usa EventBus in-memory por defecto
go run cmd/api/main.go
```

### 3. Prototipado Rápido
Validar la arquitectura event-driven antes de integrar un broker real.

---

## ✨ Características

### Thread-Safety
- ✅ Múltiples goroutines pueden publicar/suscribirse concurrentemente
- ✅ Locks granulares por tópico (no lock global)
- ✅ RWMutex para optimizar lecturas

### Ejecución Síncrona
```go
bus.Publish(ctx, "topic", payload)
// ← handlers ya se ejecutaron cuando retorna
```

**Ventaja**: En tests, no necesitas hacer:
```go
// ❌ MAL: polling o sleeps
time.Sleep(100 * time.Millisecond)
for i := 0; i < 10; i++ {
    if payment.Status == "SUCCEEDED" {
        break
    }
    time.Sleep(50 * time.Millisecond)
}

// ✅ BIEN: con bus in-memory
bus.Publish(ctx, "payments.commands", payload)
// La saga ya terminó aquí ↑
```

### Idempotencia
Los handlers pueden registrarse múltiples veces (útil en tests):
```go
subID1, _ := bus.Subscribe(ctx, "topic", handler1)
subID2, _ := bus.Subscribe(ctx, "topic", handler2)
// Ambos handlers se ejecutan por cada evento
```

### Cleanup
```go
defer bus.Unsubscribe(ctx, "topic", subscriptionID)
```

---

## 🚀 Uso Básico

### Publicar eventos
```go
bus := inmemory.NewBus()

payload := []byte(`{"type":"PaymentRequested","payment_id":"123"}`)
err := bus.Publish(context.Background(), "payments.commands", payload)
```

### Suscribirse a eventos
```go
handler := func(ctx context.Context, payload []byte) error {
    var evt struct {
        Type      string `json:"type"`
        PaymentID string `json:"payment_id"`
    }
    if err := json.Unmarshal(payload, &evt); err != nil {
        return err
    }
    
    // Procesar evento
    return paymentService.HandlePaymentRequested(ctx, evt.PaymentID)
}

subID, err := bus.Subscribe(context.Background(), "payments.commands", handler)
if err != nil {
    log.Fatal(err)
}

// Cleanup al final
defer bus.Unsubscribe(context.Background(), "payments.commands", subID)
```

---

## 🧪 Uso en Tests E2E

### Patrón: Test Environment Helper

```go
type testEnvironment struct {
    Bus             *inmemory.Bus
    PaymentSvc      *payments.Service
    WalletSvc       *wallet.Service
    subscriptionIDs []string
}

func setupTestEnvironment(t *testing.T) *testEnvironment {
    bus := inmemory.NewBus()
    
    // Crear servicios
    paySvc := payments.NewService(...)
    walletSvc := wallet.NewService(...)
    
    env := &testEnvironment{Bus: bus, PaymentSvc: paySvc, WalletSvc: walletSvc}
    
    // Suscribir handlers (igual que main.go)
    subID1, _ := bus.Subscribe(ctx, "payments.commands", func(ctx context.Context, payload []byte) error {
        var msg struct{ PaymentID string `json:"payment_id"` }
        json.Unmarshal(payload, &msg)
        return paySvc.HandlePaymentRequested(ctx, msg.PaymentID)
    })
    env.subscriptionIDs = append(env.subscriptionIDs, subID1)
    
    // ... más suscripciones ...
    
    return env
}

func (e *testEnvironment) Cleanup() {
    for _, subID := range e.subscriptionIDs {
        e.Bus.Unsubscribe(context.Background(), "", subID)
    }
}
```

### Test E2E Típico

```go
func TestPaymentHappyPath_E2E(t *testing.T) {
    env := setupTestEnvironment(t)
    defer env.Cleanup()
    
    // Seed data
    walletRepo.SeedWallet(&wallet.Wallet{
        ID:           "wallet-1",
        BalanceMinor: 100000,
    })
    
    // ACT: POST /payments
    resp := http.Post(server.URL + "/payments", body)
    
    // La saga se ejecutó síncronamente
    // NO necesitamos sleep o polling
    
    // ASSERT: GET /payments/{id}
    payment := getPayment(paymentID)
    
    if payment.Status != "SUCCEEDED" {
        t.Error("expected SUCCEEDED")
    }
}
```

**Clave**: Al retornar del `POST /payments`, la saga ya terminó porque el EventBus es síncrono.

---

## ⚠️ Limitaciones

### 1. No es para producción a escala
- No hay persistencia de eventos
- No hay particionamiento
- No hay consumer groups
- No hay rebalancing

### 2. Ejecución síncrona puede ser lenta
Si un handler es lento, bloquea `Publish()`:
```go
handler := func(ctx context.Context, payload []byte) error {
    time.Sleep(5 * time.Second) // ← bloquea el publish
    return nil
}
```

**Mitigación**: En producción, usar Kafka con handlers async.

### 3. No hay Dead Letter Queue (DLQ)
Si un handler falla, el error se retorna pero no se reintenta.

```go
err := bus.Publish(ctx, "topic", payload)
// Si algún handler falló, err != nil
// Pero los otros handlers YA se ejecutaron
```

### 4. Orden de ejecución de handlers
Los handlers se ejecutan en el orden en que se suscribieron, pero esto **no está garantizado** (es un detalle de implementación).

---

## 🔄 Migración a Kafka

Cuando migres a Kafka, solo necesitas cambiar la inicialización:

```go
// Antes (in-memory)
bus := inmemory.NewBus()

// Después (Kafka)
bus := kafka.NewEventBus(brokers, config)
```

Los servicios no cambian porque dependen de la interfaz `ports.EventBus`:

```go
type EventBus interface {
    Publish(ctx context.Context, topic string, event []byte) error
    Subscribe(ctx context.Context, topic string, handler func(context.Context, []byte) error) (string, error)
    Unsubscribe(ctx context.Context, topic, subscriptionID string) error
}
```

---

## 📊 Performance

### Benchmarks (aprox.)
```
Publish (sin subscribers):     ~500 ns/op
Publish (1 subscriber):        ~1 µs/op
Publish (10 subscribers):      ~10 µs/op
Subscribe:                     ~200 ns/op
Unsubscribe:                   ~150 ns/op
```

**Conclusión**: Suficientemente rápido para tests y desarrollo local.

---

## 🧩 Comparación con Alternatives

| Feature | In-Memory Bus | Kafka | RabbitMQ |
|---------|---------------|-------|----------|
| Setup | ✅ Ninguno | ❌ Docker/infraestructura | ❌ Docker/infraestructura |
| Tests E2E | ✅ Ideal | ⚠️ Complejo | ⚠️ Complejo |
| Persistencia | ❌ No | ✅ Sí | ✅ Sí |
| Particionamiento | ❌ No | ✅ Sí | ⚠️ Limitado |
| Orden garantizado | ✅ Sí (por tópico) | ✅ Sí (por partición) | ⚠️ Limitado |
| Producción a escala | ❌ No | ✅ Sí | ✅ Sí |
| Debugging | ✅ Fácil | ⚠️ Medio | ⚠️ Medio |

---

## 🎓 Principios de Diseño

### 1. KISS (Keep It Simple)
El código es deliberadamente simple (~100 LOC) para facilitar debugging.

### 2. Testability First
Diseñado para hacer tests E2E rápidos y determinísticos.

### 3. Interface-First
Los servicios dependen de `ports.EventBus`, no de esta implementación específica.

### 4. Thread-Safety por Defecto
Usa `sync.RWMutex` para garantizar que sea seguro usar desde múltiples goroutines.

---

## 📚 Referencias

- [Ports interface](../../../usecase/ports/eventbus.go)
- [Tests del bus](bus_test.go)
- [Ejemplo en main.go](../../../../cmd/api/main.go)
- [Tests E2E usando este bus](../../../../internal/transport/httpserver/payments_e2e_test.go)
