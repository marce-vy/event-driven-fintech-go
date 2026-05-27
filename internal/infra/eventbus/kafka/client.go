package kafka

import (
	"context"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type kafkaHeader struct {
	Key   string
	Value []byte
}

type kafkaRecord struct {
	Topic     string
	Key       []byte
	Headers   []kafkaHeader
	Value     []byte
	Partition int32
	Offset    int64
}

type fetchError struct {
	Topic     string
	Partition int32
	Err       error
}

type producerClient interface {
	Produce(ctx context.Context, record *kafkaRecord, promise func(*kafkaRecord, error))
	Close()
}

type consumerClient interface {
	PollFetches(ctx context.Context) consumerFetches
	CommitRecords(ctx context.Context, records ...*kafkaRecord) error
	Close()
}

type consumerFetches interface {
	Errors() []fetchError
	EachRecord(func(*kafkaRecord))
}

type producerClientFactory interface {
	NewProducer(cfg ProducerConfig) (producerClient, error)
}

type consumerClientFactory interface {
	NewConsumer(groupID string, topics []string, cfg ConsumerConfig) (consumerClient, error)
}

var (
	defaultProducerFactory producerClientFactory = franzFactory{}
	defaultConsumerFactory consumerClientFactory = franzFactory{}
)

type franzFactory struct{}

func (franzFactory) NewProducer(cfg ProducerConfig) (producerClient, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID),
		kgo.RequestTimeoutOverhead(cfg.RequestTimeout),
		kgo.RecordRetries(cfg.MaxRetries),
		kgo.RetryBackoffFn(func(int) time.Duration { return cfg.RetryBackoff }),
	)
	if err != nil {
		return nil, fmt.Errorf("new kafka producer client: %w", err)
	}
	return &franzProducerClient{client: client}, nil
}

func (franzFactory) NewConsumer(groupID string, topics []string, cfg ConsumerConfig) (consumerClient, error) {
	client, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ClientID(cfg.ClientID+"-"+groupID),
		kgo.ConsumerGroup(groupID),
		kgo.ConsumeTopics(topics...),
		kgo.DisableAutoCommit(),
	)
	if err != nil {
		return nil, fmt.Errorf("new kafka client for group %s: %w", groupID, err)
	}
	return &franzConsumerClient{client: client}, nil
}

type franzProducerClient struct {
	client *kgo.Client
}

func (c *franzProducerClient) Produce(ctx context.Context, record *kafkaRecord, promise func(*kafkaRecord, error)) {
	c.client.Produce(ctx, toFranzRecord(record), func(_ *kgo.Record, err error) {
		promise(record, err)
	})
}

func (c *franzProducerClient) Close() {
	c.client.Close()
}

type franzConsumerClient struct {
	client *kgo.Client
}

func (c *franzConsumerClient) PollFetches(ctx context.Context) consumerFetches {
	return franzFetches{fetches: c.client.PollFetches(ctx)}
}

func (c *franzConsumerClient) CommitRecords(ctx context.Context, records ...*kafkaRecord) error {
	franzRecords := make([]*kgo.Record, 0, len(records))
	for _, record := range records {
		franzRecords = append(franzRecords, toFranzRecord(record))
	}
	return c.client.CommitRecords(ctx, franzRecords...)
}

func (c *franzConsumerClient) Close() {
	c.client.Close()
}

type franzFetches struct {
	fetches kgo.Fetches
}

func (f franzFetches) Errors() []fetchError {
	source := f.fetches.Errors()
	out := make([]fetchError, 0, len(source))
	for _, item := range source {
		out = append(out, fetchError{
			Topic:     item.Topic,
			Partition: item.Partition,
			Err:       item.Err,
		})
	}
	return out
}

func (f franzFetches) EachRecord(fn func(*kafkaRecord)) {
	f.fetches.EachRecord(func(record *kgo.Record) {
		fn(fromFranzRecord(record))
	})
}

func toFranzRecord(record *kafkaRecord) *kgo.Record {
	headers := make([]kgo.RecordHeader, 0, len(record.Headers))
	for _, header := range record.Headers {
		headers = append(headers, kgo.RecordHeader{
			Key:   header.Key,
			Value: header.Value,
		})
	}
	return &kgo.Record{
		Topic:     record.Topic,
		Key:       record.Key,
		Headers:   headers,
		Value:     record.Value,
		Partition: record.Partition,
		Offset:    record.Offset,
	}
}

func fromFranzRecord(record *kgo.Record) *kafkaRecord {
	headers := make([]kafkaHeader, 0, len(record.Headers))
	for _, header := range record.Headers {
		headers = append(headers, kafkaHeader{
			Key:   header.Key,
			Value: header.Value,
		})
	}
	return &kafkaRecord{
		Topic:     record.Topic,
		Key:       record.Key,
		Headers:   headers,
		Value:     record.Value,
		Partition: record.Partition,
		Offset:    record.Offset,
	}
}
