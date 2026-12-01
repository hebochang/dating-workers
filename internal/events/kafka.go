package events

import (
	"context"
	"errors"
	"time"

	"github.com/segmentio/kafka-go"
)

type KafkaOption func(*kafka.Writer)

func WithKafkaTransport(transport kafka.RoundTripper) KafkaOption {
	return func(writer *kafka.Writer) { writer.Transport = transport }
}

type KafkaPublisher struct {
	writer *kafka.Writer
}

func NewKafkaPublisher(brokers []string, topic string, options ...KafkaOption) (*KafkaPublisher, error) {
	if len(brokers) == 0 || topic == "" {
		return nil, errors.New("Kafka brokers and topic are required")
	}
	writer := &kafka.Writer{
		Addr: kafka.TCP(brokers...), Topic: topic, Balancer: &kafka.Hash{},
		RequiredAcks: kafka.RequireAll, Async: false, BatchTimeout: 10 * time.Millisecond,
		WriteTimeout: 10 * time.Second, ReadTimeout: 10 * time.Second,
		AllowAutoTopicCreation: false,
	}
	for _, option := range options {
		option(writer)
	}
	return &KafkaPublisher{writer: writer}, nil
}

func (p *KafkaPublisher) Publish(ctx context.Context, event Envelope) error {
	payload, err := Encode(event)
	if err != nil {
		return err
	}
	return p.writer.WriteMessages(ctx, kafka.Message{
		Key: []byte(event.Key()), Value: payload, Time: event.OccurredAt,
		Headers: []kafka.Header{{Key: "event-id", Value: []byte(event.ID)}},
	})
}

func (p *KafkaPublisher) Close() error {
	return p.writer.Close()
}
