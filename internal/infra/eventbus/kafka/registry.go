package kafka

import "context"

// HandlerSpec defines a Kafka consumer handler for topic + event type.
type HandlerSpec struct {
	Name          string
	Topic         string
	EventType     string
	ConsumerGroup string
	Handler       func(context.Context, []byte) error
}

type registeredHandler struct {
	name    string
	handler func(context.Context, []byte) error
}

type handlerRegistry struct {
	entries map[string]map[string]registeredHandler
}

func newRegistry(specs []HandlerSpec) handlerRegistry {
	entries := make(map[string]map[string]registeredHandler)
	for _, spec := range specs {
		if entries[spec.Topic] == nil {
			entries[spec.Topic] = make(map[string]registeredHandler)
		}
		entries[spec.Topic][spec.EventType] = registeredHandler{
			name:    spec.Name,
			handler: spec.Handler,
		}
	}
	return handlerRegistry{entries: entries}
}

func (r handlerRegistry) find(topic, eventType string) (registeredHandler, bool) {
	byTopic := r.entries[topic]
	if byTopic == nil {
		return registeredHandler{}, false
	}
	if h, ok := byTopic[eventType]; ok {
		return h, true
	}
	if h, ok := byTopic[""]; ok {
		return h, true
	}
	return registeredHandler{}, false
}
