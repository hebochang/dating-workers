package events

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"
)

type KafkaConsumerOptions struct {
	Brokers      []string
	Topic        string
	GroupID      string
	ConsumerName string
	Dialer       *kafka.Dialer
	RetryDelay   time.Duration
	MaxAttempts  int
	OnError      func(error)
}

type KafkaConsumer struct {
	reader  *kafka.Reader
	db      *sql.DB
	handler Handler
	options KafkaConsumerOptions
}

func NewKafkaConsumer(db *sql.DB, handler Handler, options KafkaConsumerOptions) (*KafkaConsumer, error) {
	if db == nil || handler == nil {
		return nil, errors.New("consumer database and handler are required")
	}
	if len(options.Brokers) == 0 || options.Topic == "" || options.GroupID == "" ||
		!validKey(options.ConsumerName) || options.RetryDelay <= 0 || options.MaxAttempts < 1 {
		return nil, errors.New("invalid Kafka consumer options")
	}
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: options.Brokers, Topic: options.Topic, GroupID: options.GroupID,
		Dialer: options.Dialer, CommitInterval: 0,
		MinBytes: 1, MaxBytes: 1024 * 1024, MaxWait: time.Second,
		StartOffset: kafka.FirstOffset,
	})
	return &KafkaConsumer{reader: reader, db: db, handler: handler, options: options}, nil
}

// Run fetches and commits synchronously. A failed handler blocks this consumer
// and keeps its offset uncommitted. Multiple instances provide parallelism via
// Kafka partitions; domain sequence checks are still required in each handler.
func (c *KafkaConsumer) Run(ctx context.Context) error {
	for {
		message, err := c.reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		event, err := Decode(message.Value)
		if err != nil {
			return fmt.Errorf("invalid event at partition %d offset %d: %w", message.Partition, message.Offset, err)
		}
		if err := c.process(ctx, event); err != nil {
			return err
		}
		if err := c.reader.CommitMessages(ctx, message); err != nil {
			// Processing may already be committed. The database receipt makes a
			// redelivery safe after a consumer restart.
			return fmt.Errorf("commit Kafka offset: %w", err)
		}
	}
}

func (c *KafkaConsumer) process(ctx context.Context, event Envelope) error {
	var lastError error
	for attempt := 0; attempt < c.options.MaxAttempts; attempt++ {
		_, lastError = ProcessOnce(ctx, c.db, c.options.ConsumerName, event, c.handler)
		if lastError == nil {
			return nil
		}
		if errors.Is(lastError, ErrHandlerNotImplemented) || errors.Is(lastError, ErrEventIDConflict) {
			return lastError
		}
		if c.options.OnError != nil {
			c.options.OnError(lastError)
		}
		if attempt+1 < c.options.MaxAttempts {
			timer := time.NewTimer(c.options.RetryDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			case <-timer.C:
			}
		}
	}
	return fmt.Errorf("event handler exhausted retries: %w", lastError)
}

func (c *KafkaConsumer) Close() error {
	return c.reader.Close()
}
