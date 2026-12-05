// Package chatprojector materializes accepted messages and routes replayable
// deliveries. Each delivery partition has one ordered consumer in the group.
package chatprojector

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/99xiangqin/dating-shared/chatstore"
	"github.com/99xiangqin/dating-shared/dependencies"
	common "github.com/99xiangqin/dating-shared/gen/dating/common/v1"
	interaction "github.com/99xiangqin/dating-shared/gen/dating/interaction/v1"
	"github.com/segmentio/kafka-go"
	"google.golang.org/protobuf/proto"
)

const AcceptedTopic = "dating.chat.accepted.v1"
const InboxTopic = "dating.chat.inbox.v1"

type projector struct {
	store   *chatstore.Store
	clients *dependencies.Clients
	writer  *kafka.Writer
}

func Run(ctx context.Context, store *chatstore.Store, clients *dependencies.Clients) error {
	writer := &kafka.Writer{Addr: kafka.TCP(clients.Brokers...), Topic: InboxTopic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, Transport: clients.KafkaTransport, BatchTimeout: 2 * time.Millisecond}
	defer writer.Close()
	p := projector{store, clients, writer}
	group, err := kafka.NewConsumerGroup(kafka.ConsumerGroupConfig{ID: "dating-chat-projection-v1", Brokers: clients.Brokers, Topics: []string{AcceptedTopic, InboxTopic}, Dialer: clients.KafkaDialer, StartOffset: kafka.FirstOffset})
	if err != nil {
		return err
	}
	defer group.Close()
	for {
		generation, err := group.Next(ctx)
		if err != nil {
			return err
		}
		for topic, assignments := range generation.Assignments {
			for _, assignment := range assignments {
				generation.Start(func(ctx context.Context) {
					if err := p.partition(ctx, generation, topic, assignment); err != nil && ctx.Err() == nil {
						log.Printf("chat projection %s/%d paused: %v", topic, assignment.ID, err)
					}
				})
			}
		}
	}
}

func (p *projector) partition(ctx context.Context, generation *kafka.Generation, topic string, assignment kafka.PartitionAssignment) error {
	reader := kafka.NewReader(kafka.ReaderConfig{Brokers: p.clients.Brokers, Dialer: p.clients.KafkaDialer, Topic: topic, Partition: assignment.ID, MinBytes: 1, MaxBytes: 2 << 20, MaxWait: 100 * time.Millisecond, IsolationLevel: kafka.ReadCommitted, OffsetOutOfRangeError: true})
	defer reader.Close()
	if err := reader.SetOffset(assignment.Offset); err != nil {
		return err
	}
	for {
		first, err := reader.ReadMessage(ctx)
		if err != nil {
			return err
		}
		records := []kafka.Message{first}
		window, cancel := context.WithTimeout(ctx, 2*time.Millisecond)
		for len(records) < 128 {
			record, readErr := reader.ReadMessage(window)
			if readErr != nil {
				cancel()
				if !errors.Is(readErr, context.DeadlineExceeded) {
					return readErr
				}
				break
			}
			records = append(records, record)
		}
		cancel()
		if err := p.applyBatch(ctx, records); err != nil {
			return err
		}
		nextOffset := records[len(records)-1].Offset + 1
		if err := generation.CommitOffsets(map[string]map[int]int64{topic: {assignment.ID: nextOffset}}); err != nil {
			return err
		}
	}
}

// Serialize records with the same key even if Kafka redelivers a batch. Other
// conversations (or inbox owners) can make progress in parallel. Commit the
// offset only after every key in the batch has reached durable storage.
func (p *projector) applyBatch(ctx context.Context, records []kafka.Message) error {
	byKey := make(map[string][]kafka.Message)
	for _, r := range records {
		key := string(r.Key)
		byKey[key] = append(byKey[key], r)
	}
	var running sync.WaitGroup
	slots := make(chan struct{}, 8)
	for _, batch := range byKey {
		slots <- struct{}{}
		running.Go(func() {
			defer func() { <-slots }()
			for _, record := range batch {
				for ctx.Err() == nil {
					if err := p.apply(ctx, record); err != nil {
						log.Printf("chat projection retry %s/%d at %d: %v", record.Topic, record.Partition, record.Offset, err)
					} else {
						break
					}
					select {
					case <-ctx.Done():
						return
					case <-time.After(time.Second):
					}
				}
			}
		})
	}
	running.Wait()
	return ctx.Err()
}

func (p *projector) apply(ctx context.Context, record kafka.Message) error {
	if record.Topic == AcceptedTopic {
		var event interaction.ChatAccepted
		if err := proto.Unmarshal(record.Value, &event); err != nil {
			return err
		}
		m := event.GetMessage()
		if m.GetMessageId() == "" || event.FirstUserId == "" || event.SecondUserId == "" || event.FirstUserId == event.SecondUserId {
			return errors.New("invalid accepted chat event")
		}
		if err := p.store.PutMessage(ctx, m); err != nil {
			return err
		}
		body, err := proto.Marshal(m)
		if err != nil {
			return err
		}
		return p.writer.WriteMessages(ctx, kafka.Message{Key: []byte(event.FirstUserId), Value: body}, kafka.Message{Key: []byte(event.SecondUserId), Value: body})
	}
	if record.Topic != InboxTopic {
		return fmt.Errorf("unexpected chat topic %s", record.Topic)
	}
	var message common.ChatMessage
	if err := proto.Unmarshal(record.Value, &message); err != nil {
		return err
	}
	if message.GetMessageId() == "" || len(record.Key) == 0 {
		return errors.New("invalid inbox record")
	}
	// The topic has fixed partition count and is keyed by account. Its partition
	// offset plus one is a stable, sparse cursor even when a record is replayed.
	owner := string(record.Key)
	if err := p.store.PutConversationHead(ctx, owner, &message); err != nil {
		return err
	}
	if err := p.store.PutDelivery(ctx, owner, uint64(record.Offset)+1, &message); err != nil {
		return err
	}
	// Keep the offset uncommitted until the wake-up has reached Redis. An
	// interrupted subscriber catches up from its durable cursor on recovery.
	return p.clients.Redis.Publish(ctx, "dating:inbox:"+owner, "").Err()
}
