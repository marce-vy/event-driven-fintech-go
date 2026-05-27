package kafka

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
)

// Logger is the minimal structured logger needed by producer and consumer adapters.
type Logger interface {
	Printf(format string, v ...any)
}

// ProducerConfig contains runtime configuration for the Kafka producer.
type ProducerConfig struct {
	Brokers        []string
	ClientID       string
	ProducerName   string
	RequestTimeout time.Duration
	RetryBackoff   time.Duration
	MaxRetries     int
}

// Producer publishes message.Message into Kafka topics.
type Producer struct {
	client producerClient
	logger Logger
	name   string
}

func NewProducer(cfg ProducerConfig, logger Logger) (*Producer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("kafka producer brokers are required")
	}
	if cfg.ClientID == "" {
		cfg.ClientID = "event-driven-fintech-go"
	}
	if cfg.ProducerName == "" {
		cfg.ProducerName = cfg.ClientID
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 10 * time.Second
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = 500 * time.Millisecond
	}
	if cfg.MaxRetries < 0 {
		cfg.MaxRetries = 0
	}
	if logger == nil {
		logger = log.Default()
	}

	client, err := defaultProducerFactory.NewProducer(cfg)
	if err != nil {
		return nil, err
	}

	return &Producer{client: client, logger: logger, name: cfg.ProducerName}, nil
}

func (p *Producer) Publish(ctx context.Context, msg message.Message) error {
	start := time.Now()

	record := p.buildRecord(msg)
	errCh := make(chan error, 1)
	p.client.Produce(ctx, record, func(_ *kafkaRecord, err error) {
		errCh <- err
	})

	select {
	case <-ctx.Done():
		p.logger.Printf("event=message_publish topic=%q key=%q type=%q version=%q message_id=%q correlation_id=%q status=%q duration_ms=%d error=%q",
			msg.Topic,
			msg.Key,
			header(msg.Headers, "event_type", "type"),
			header(msg.Headers, "event_version", "version"),
			msg.Headers["message_id"],
			msg.Headers["correlation_id"],
			"fail",
			time.Since(start).Milliseconds(),
			ctx.Err().Error(),
		)
		return ctx.Err()
	case err := <-errCh:
		if err != nil {
			p.logger.Printf("event=message_publish topic=%q key=%q type=%q version=%q message_id=%q correlation_id=%q status=%q duration_ms=%d error=%q",
				msg.Topic,
				msg.Key,
				header(msg.Headers, "event_type", "type"),
				header(msg.Headers, "event_version", "version"),
				msg.Headers["message_id"],
				msg.Headers["correlation_id"],
				"fail",
				time.Since(start).Milliseconds(),
				err.Error(),
			)
			return err
		}
	}

	p.logger.Printf("event=message_publish topic=%q key=%q type=%q version=%q message_id=%q correlation_id=%q producer=%q status=%q duration_ms=%d",
		msg.Topic,
		msg.Key,
		header(msg.Headers, "event_type", "type"),
		header(msg.Headers, "event_version", "version"),
		msg.Headers["message_id"],
		msg.Headers["correlation_id"],
		header(msg.Headers, "producer"),
		"success",
		time.Since(start).Milliseconds(),
	)
	return nil
}

func (p *Producer) buildRecord(msg message.Message) *kafkaRecord {
	headers := make([]kafkaHeader, 0, len(msg.Headers)+1)

	copied := map[string]string{}
	for k, v := range msg.Headers {
		copied[k] = v
	}

	if copied["producer"] == "" {
		copied["producer"] = p.name
	}

	for k, v := range copied {
		headers = append(headers, kafkaHeader{Key: k, Value: []byte(v)})
	}

	return &kafkaRecord{
		Topic:   msg.Topic,
		Key:     []byte(msg.Key),
		Headers: headers,
		Value:   msg.Value,
	}
}

func (p *Producer) Close() {
	if p.client != nil {
		p.client.Close()
	}
}

func header(headers map[string]string, keys ...string) string {
	for _, key := range keys {
		if v := headers[key]; v != "" {
			return v
		}
	}
	return ""
}
