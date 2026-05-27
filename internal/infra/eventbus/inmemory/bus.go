package inmemory

import (
	"context"
	"sync"
	"sync/atomic"
)

type handlerFunc func(context.Context, []byte) error

type topicSubs struct {
	mu   sync.RWMutex
	subs map[string]handlerFunc
}

// Bus es una implementación in-memory y threadsafe de un EventBus.
type Bus struct {
	mu     sync.RWMutex
	topics map[string]*topicSubs
	seq    atomic.Uint64
}

func NewBus() *Bus {
	return &Bus{
		topics: make(map[string]*topicSubs),
	}
}

func (b *Bus) Publish(ctx context.Context, topic string, event []byte) error {
	ts := b.getTopic(topic)
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	for _, h := range ts.subs {
		// Ejecutar handlers de forma síncrona y simple; versiones avanzadas pueden hacer fan-out async.
		_ = h(ctx, event)
	}
	return nil
}

func (b *Bus) Subscribe(_ context.Context, topic string, handler func(context.Context, []byte) error) (string, error) {
	ts := b.getTopic(topic)
	id := b.nextID()
	ts.mu.Lock()
	defer ts.mu.Unlock()
	ts.subs[id] = handler
	return id, nil
}

func (b *Bus) Unsubscribe(_ context.Context, topic, subscriptionID string) error {
	ts := b.getTopic(topic)
	ts.mu.Lock()
	defer ts.mu.Unlock()
	delete(ts.subs, subscriptionID)
	return nil
}

// Close limpia todas las suscripciones.
func (b *Bus) Close() error {
	b.mu.Lock()
	b.topics = make(map[string]*topicSubs)
	b.mu.Unlock()
	return nil
}

// SubscriberCount expone la cantidad de suscriptores por topic (útil para tests).
func (b *Bus) SubscriberCount(topic string) int {
	ts := b.getTopic(topic)
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	return len(ts.subs)
}

func (b *Bus) getTopic(topic string) *topicSubs {
	b.mu.RLock()
	ts, ok := b.topics[topic]
	b.mu.RUnlock()
	if ok {
		return ts
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if ts, ok = b.topics[topic]; ok {
		return ts
	}
	ts = &topicSubs{subs: make(map[string]handlerFunc)}
	b.topics[topic] = ts
	return ts
}

func (b *Bus) nextID() string {
	n := b.seq.Add(1)
	// id incremental legible, suficiente para un bus in-memory
	return "sub-" + itoa(n)
}

// itoa convierte uint64 a string sin deps externas.
func itoa(n uint64) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte // suficiente para uint64
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}
