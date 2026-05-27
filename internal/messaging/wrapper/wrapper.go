package wrapper

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/errtax"
	"github.com/marce-vy/event-driven-fintech-go/internal/messaging/message"
)

// Logger is the minimal logger interface needed by the wrapper.
type Logger interface {
	Printf(format string, v ...any)
}

var (
	// ErrWaitTimeout se devuelve cuando el waitgroup no termina en el timeout dado.
	ErrWaitTimeout = errors.New("handlers wait timeout")
)

// WrapHandler agrega trazas, seguimiento de WaitGroup y respeto por contexto cancelado.
// Usalo en adapters de consumo (Kafka, buses) para decidir commits.
func WrapHandler(name, topic string, wg *sync.WaitGroup, logger Logger, handler func(context.Context, []byte) error) func(context.Context, []byte) error {
	// fallback a log.Printf si no se inyecta logger
	if logger == nil {
		logger = log.Default()
	}

	return func(ctx context.Context, payload []byte) error {
		start := time.Now()
		fields := consumerLogFields{
			consumerGroup:  message.Header(ctx, "consumer_group"),
			handler:        name,
			topic:          topic,
			partition:      message.Header(ctx, "partition"),
			offset:         message.Header(ctx, "offset"),
			key:            message.Header(ctx, "key"),
			msgType:        message.Header(ctx, "type"),
			version:        message.Header(ctx, "version"),
			messageID:      message.Header(ctx, "message_id"),
			correlationID:  message.Header(ctx, "correlation_id"),
			status:         "success",
			durationMillis: 0,
			errorKind:      "",
			errText:        "",
		}

		select {
		case <-ctx.Done():
			fields.status = "retry"
			fields.errorKind = kindToString(errtax.Classify(ctx.Err()))
			fields.errText = ctx.Err().Error()
			fields.durationMillis = time.Since(start).Milliseconds()
			logger.Printf("event=message_consume %s", fields.logfmt())
			return ctx.Err()
		default:
		}

		wg.Add(1)
		defer wg.Done()
		logger.Printf("event=message_consume_start %s", fields.logfmt())

		err := handler(ctx, payload)
		if err != nil {
			kind := errtax.Classify(err)
			fields.errorKind = kindToString(kind)
			fields.errText = err.Error()
			switch kind {
			case errtax.KindRetryable:
				fields.status = "retry"
			case errtax.KindPoison:
				fields.status = "poison"
			default:
				fields.status = "retry"
			}
			fields.durationMillis = time.Since(start).Milliseconds()
			logger.Printf("event=message_consume %s", fields.logfmt())
			return err
		}

		fields.durationMillis = time.Since(start).Milliseconds()
		// TODO(observability): replace context-based consume_status with a typed transport contract.
		// Proposed next iteration:
		//   1) handlers return ConsumeResult{Status, Err} instead of mutating context.
		//   2) wrapper logs status from ConsumeResult.
		//   3) adapter maps ConsumeResult.Err to commit/no-commit semantics.
		// Current context header approach is a temporary bridge to support "ignored" without changing business logic.
		if message.Header(ctx, "consume_status") == "ignored" {
			fields.status = "ignored"
		}
		logger.Printf("event=message_consume %s", fields.logfmt())
		return nil
	}
}

type consumerLogFields struct {
	consumerGroup  string
	handler        string
	topic          string
	partition      string
	offset         string
	key            string
	msgType        string
	version        string
	messageID      string
	correlationID  string
	status         string
	durationMillis int64
	errorKind      string
	errText        string
}

func (f consumerLogFields) logfmt() string {
	return fmt.Sprintf(
		"consumer_group=%q handler=%q topic=%q partition=%q offset=%q key=%q type=%q version=%q message_id=%q correlation_id=%q status=%q duration_ms=%d error_kind=%q error=%q",
		f.consumerGroup,
		f.handler,
		f.topic,
		f.partition,
		f.offset,
		f.key,
		f.msgType,
		f.version,
		f.messageID,
		f.correlationID,
		f.status,
		f.durationMillis,
		f.errorKind,
		f.errText,
	)
}

func kindToString(kind errtax.Kind) string {
	switch kind {
	case errtax.KindRetryable:
		return "retryable"
	case errtax.KindPoison:
		return "poison"
	default:
		return "unknown"
	}
}

// WaitForHandlers espera a que el WaitGroup termine o vence por timeout/context.
func WaitForHandlers(ctx context.Context, wg *sync.WaitGroup, timeout time.Duration, logger Logger) error {
	if logger == nil {
		logger = log.Default()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-time.After(timeout):
		logger.Printf("handler wait timeout after %v", timeout)
		return ErrWaitTimeout
	case <-ctx.Done():
		logger.Printf("handler wait canceled: %v", ctx.Err())
		return ctx.Err()
	}
}
