package message

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrMissingType    = errors.New("message type is required")
	ErrMissingVersion = errors.New("message version is required")
)

// Message representa el mensaje a publicar en el bus.
type Message struct {
	Topic   string
	Key     string
	Value   []byte
	Headers map[string]string
}

type options struct {
	msgType       string
	version       string
	correlationID string
	messageID     string
	causationID   string
	aggregateID   string
	producer      string
}

// Option configura metadatos del mensaje.
type Option func(*options)

// WithType define el tipo del mensaje.
func WithType(msgType string) Option {
	return func(o *options) {
		o.msgType = msgType
	}
}

// WithVersion define la versión del mensaje.
func WithVersion(version string) Option {
	return func(o *options) {
		o.version = version
	}
}

// WithCorrelationID define el correlation_id del mensaje.
func WithCorrelationID(correlationID string) Option {
	return func(o *options) {
		o.correlationID = correlationID
	}
}

// WithMessageID define un message_id explícito para el mensaje.
func WithMessageID(messageID string) Option {
	return func(o *options) {
		o.messageID = messageID
	}
}

// WithCausationID define el causation_id del mensaje.
func WithCausationID(causationID string) Option {
	return func(o *options) {
		o.causationID = causationID
	}
}

// WithAggregateID define el aggregate_id del mensaje.
func WithAggregateID(aggregateID string) Option {
	return func(o *options) {
		o.aggregateID = aggregateID
	}
}

// WithProducer define el productor/service name del mensaje.
func WithProducer(producer string) Option {
	return func(o *options) {
		o.producer = producer
	}
}

// New crea un Message serializando el payload y adjuntando headers.
func New(topic, key string, payload any, opts ...Option) (Message, error) {
	cfg := options{}
	for _, opt := range opts {
		opt(&cfg)
	}

	if cfg.msgType == "" {
		return Message{}, ErrMissingType
	}

	if cfg.version == "" {
		return Message{}, ErrMissingVersion
	}

	messageID := cfg.messageID
	if messageID == "" {
		var err error
		messageID, err = newUUID()
		if err != nil {
			return Message{}, err
		}
	}

	occurredAt := time.Now().UTC().Format(time.RFC3339Nano)
	if cfg.correlationID == "" {
		cfg.correlationID = messageID
	}
	if cfg.causationID == "" {
		cfg.causationID = cfg.correlationID
	}
	if cfg.aggregateID == "" {
		cfg.aggregateID = key
	}
	if cfg.producer == "" {
		cfg.producer = "unknown"
	}

	value, err := json.Marshal(payload)
	if err != nil {
		return Message{}, err
	}

	headers := map[string]string{
		"event_type":     cfg.msgType,
		"event_version":  cfg.version,
		"aggregate_id":   cfg.aggregateID,
		"type":           cfg.msgType,
		"version":        cfg.version,
		"message_id":     messageID,
		"correlation_id": cfg.correlationID,
		"causation_id":   cfg.causationID,
		"occurred_at":    occurredAt,
		"producer":       cfg.producer,
	}

	return Message{
		Topic:   topic,
		Key:     key,
		Value:   value,
		Headers: headers,
	}, nil
}

func newUUID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80

	hexStr := hex.EncodeToString(b[:])
	return hexStr[0:8] + "-" + hexStr[8:12] + "-" + hexStr[12:16] + "-" + hexStr[16:20] + "-" + hexStr[20:32], nil
}
