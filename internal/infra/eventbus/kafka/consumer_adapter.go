package kafka

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"sync"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/wrapper"
)

// ConsumerConfig contains runtime configuration for Kafka consumers.
type ConsumerConfig struct {
	Brokers       []string
	ClientID      string
	PollTimeout   time.Duration
	CommitTimeout time.Duration
}

// ConsumerAdapter runs one real Kafka consumer group per configured group.
type ConsumerAdapter struct {
	log     Logger
	timeout time.Duration

	groups []*groupRunner
	wg     sync.WaitGroup
}

type groupRunner struct {
	groupID string
	client  consumerClient
	log     Logger

	registry handlerRegistry
	wg       *sync.WaitGroup

	pollTimeout   time.Duration
	commitTimeout time.Duration
}

func NewConsumerAdapter(cfg ConsumerConfig, specs []HandlerSpec, shutdownTimeout time.Duration, logger Logger) (*ConsumerAdapter, error) {
	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("kafka consumer brokers are required")
	}
	if cfg.ClientID == "" {
		cfg.ClientID = "event-driven-fintech-go"
	}
	if cfg.PollTimeout <= 0 {
		cfg.PollTimeout = 2 * time.Second
	}
	if cfg.CommitTimeout <= 0 {
		cfg.CommitTimeout = 5 * time.Second
	}
	if shutdownTimeout <= 0 {
		shutdownTimeout = 10 * time.Second
	}
	if logger == nil {
		logger = log.Default()
	}

	grouped := groupByConsumerGroup(specs)
	runners := make([]*groupRunner, 0, len(grouped))

	for groupID, groupSpecs := range grouped {
		topics := uniqueTopics(groupSpecs)
		client, err := defaultConsumerFactory.NewConsumer(groupID, topics, cfg)
		if err != nil {
			closeRunners(runners)
			return nil, err
		}

		runners = append(runners, &groupRunner{
			groupID:       groupID,
			client:        client,
			log:           logger,
			registry:      newRegistry(groupSpecs),
			pollTimeout:   cfg.PollTimeout,
			commitTimeout: cfg.CommitTimeout,
		})
	}

	return &ConsumerAdapter{
		log:     logger,
		timeout: shutdownTimeout,
		groups:  runners,
	}, nil
}

func (a *ConsumerAdapter) Run(ctx context.Context) error {
	for _, gr := range a.groups {
		gr.wg = &a.wg
		go gr.loop(ctx)
	}
	return nil
}

func (a *ConsumerAdapter) Shutdown(ctx context.Context) error {
	for _, gr := range a.groups {
		if gr.client != nil {
			gr.client.Close()
		}
	}
	return wrapper.WaitForHandlers(ctx, &a.wg, a.timeout, a.log)
}

func (g *groupRunner) loop(ctx context.Context) {
	for {
		if err := ctx.Err(); err != nil {
			return
		}

		pollCtx, cancel := context.WithTimeout(ctx, g.pollTimeout)
		fetches := g.client.PollFetches(pollCtx)
		cancel()

		if errs := fetches.Errors(); len(errs) > 0 {
			for _, fetchErr := range errs {
				if errors.Is(fetchErr.Err, context.Canceled) || errors.Is(fetchErr.Err, context.DeadlineExceeded) {
					continue
				}
				g.log.Printf("event=message_poll_error consumer_group=%q topic=%q partition=%d error=%q",
					g.groupID,
					fetchErr.Topic,
					fetchErr.Partition,
					fetchErr.Err.Error(),
				)
			}
		}

		fetches.EachRecord(func(record *kafkaRecord) {
			g.handleRecord(ctx, record)
		})
	}
}

func (g *groupRunner) handleRecord(ctx context.Context, record *kafkaRecord) {
	headers := recordHeaders(record)
	eventType := header(headers, "event_type", "type")
	if eventType == "" {
		eventType = eventTypeFromPayload(record.Value)
	}

	registration, ok := g.registry.find(record.Topic, eventType)
	if !ok {
		g.log.Printf("event=message_consume_no_handler consumer_group=%q topic=%q event_type=%q partition=%d offset=%d status=%q",
			g.groupID,
			record.Topic,
			eventType,
			record.Partition,
			record.Offset,
			"ignored",
		)
		if err := g.commit(ctx, record); err != nil {
			g.log.Printf("event=message_commit consumer_group=%q topic=%q partition=%d offset=%d status=%q error=%q",
				g.groupID,
				record.Topic,
				record.Partition,
				record.Offset,
				"fail",
				err.Error(),
			)
		}
		return
	}

	headers["consumer_group"] = g.groupID
	headers["topic"] = record.Topic
	headers["partition"] = fmt.Sprintf("%d", record.Partition)
	headers["offset"] = fmt.Sprintf("%d", record.Offset)
	headers["key"] = string(record.Key)
	if headers["type"] == "" && headers["event_type"] != "" {
		headers["type"] = headers["event_type"]
	}
	if headers["version"] == "" && headers["event_version"] != "" {
		headers["version"] = headers["event_version"]
	}

	msgCtx := message.WithHeaders(ctx, headers)
	wrapped := wrapper.WrapHandler(registration.name, record.Topic, g.wg, g.log, registration.handler)

	g.log.Printf("event=message_received consumer_group=%q topic=%q event_type=%q partition=%d offset=%d key=%q",
		g.groupID,
		record.Topic,
		eventType,
		record.Partition,
		record.Offset,
		string(record.Key),
	)

	if err := wrapped(msgCtx, record.Value); err != nil {
		g.log.Printf("event=message_process consumer_group=%q topic=%q event_type=%q partition=%d offset=%d status=%q error=%q",
			g.groupID,
			record.Topic,
			eventType,
			record.Partition,
			record.Offset,
			"fail",
			err.Error(),
		)
		return
	}

	if err := g.commit(ctx, record); err != nil {
		g.log.Printf("event=message_commit consumer_group=%q topic=%q event_type=%q partition=%d offset=%d status=%q error=%q",
			g.groupID,
			record.Topic,
			eventType,
			record.Partition,
			record.Offset,
			"fail",
			err.Error(),
		)
		return
	}

	g.log.Printf("event=message_commit consumer_group=%q topic=%q event_type=%q partition=%d offset=%d status=%q",
		g.groupID,
		record.Topic,
		eventType,
		record.Partition,
		record.Offset,
		"success",
	)
}

func (g *groupRunner) commit(ctx context.Context, record *kafkaRecord) error {
	commitCtx, cancel := context.WithTimeout(ctx, g.commitTimeout)
	defer cancel()
	return g.client.CommitRecords(commitCtx, record)
}

func groupByConsumerGroup(specs []HandlerSpec) map[string][]HandlerSpec {
	out := make(map[string][]HandlerSpec)
	for _, spec := range specs {
		if spec.ConsumerGroup == "" {
			continue
		}
		out[spec.ConsumerGroup] = append(out[spec.ConsumerGroup], spec)
	}
	return out
}

func uniqueTopics(specs []HandlerSpec) []string {
	set := make(map[string]struct{})
	for _, spec := range specs {
		if spec.Topic != "" {
			set[spec.Topic] = struct{}{}
		}
	}
	out := make([]string, 0, len(set))
	for topic := range set {
		out = append(out, topic)
	}
	sort.Strings(out)
	return out
}

func recordHeaders(record *kafkaRecord) map[string]string {
	out := make(map[string]string, len(record.Headers))
	for _, h := range record.Headers {
		out[h.Key] = string(h.Value)
	}
	return out
}

func closeRunners(runners []*groupRunner) {
	for _, runner := range runners {
		if runner.client != nil {
			runner.client.Close()
		}
	}
}
