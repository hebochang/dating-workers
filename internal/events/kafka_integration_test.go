package events

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
)

func TestKafkaRelayRoundTrip(t *testing.T) {
	brokerList := os.Getenv("EVENTS_KAFKA_TEST_BROKERS")
	if brokerList == "" {
		t.Skip("set EVENTS_KAFKA_TEST_BROKERS and EVENTS_MYSQL_TEST_DSN for Kafka round-trip tests")
	}
	db := integrationDatabase(t)
	brokers := strings.Split(brokerList, ",")
	topic := fmt.Sprintf("events-test-%d", time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	client := &kafka.Client{Addr: kafka.TCP(brokers...), Timeout: 10 * time.Second}
	created, err := client.CreateTopics(ctx, &kafka.CreateTopicsRequest{
		Topics: []kafka.TopicConfig{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := created.Errors[topic]; err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cleanupCancel()
		if _, err := client.DeleteTopics(cleanupCtx, &kafka.DeleteTopicsRequest{Topics: []string{topic}}); err != nil {
			t.Errorf("delete isolated test topic: %v", err)
		}
	})
	if _, err := db.ExecContext(ctx, "CREATE TABLE test_effect (id INT PRIMARY KEY, total INT NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO test_effect VALUES (1, 0)"); err != nil {
		t.Fatal(err)
	}
	event := testEvent()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := Append(ctx, tx, event); err != nil {
		tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	publisher, err := NewKafkaPublisher(brokers, topic)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { publisher.Close() })
	relay, err := NewRelay(NewSQLStore(db), publisher, DefaultRelayOptions())
	if err != nil {
		t.Fatal(err)
	}
	completed, err := relay.RunOnce(ctx)
	if err != nil || completed != 1 {
		t.Fatalf("SQL-to-Kafka relay failed: completed=%d err=%v", completed, err)
	}
	var delivered int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM platform_outbox WHERE delivered_at IS NOT NULL").Scan(&delivered); err != nil || delivered != 1 {
		t.Fatalf("publication was not acknowledged in SQL: count=%d err=%v", delivered, err)
	}
	// Simulate re-publication after a crash between broker ACK and outbox ACK.
	if err := publisher.Publish(ctx, event); err != nil {
		t.Fatal(err)
	}
	options := KafkaConsumerOptions{
		Brokers: brokers, Topic: topic, GroupID: topic + "-group", ConsumerName: "roundtrip",
		RetryDelay: 10 * time.Millisecond, MaxAttempts: 2,
	}
	consumer, err := NewKafkaConsumer(db, func(ctx context.Context, tx *sql.Tx, _ Envelope) error {
		_, err := tx.ExecContext(ctx, "UPDATE test_effect SET total = total + 1 WHERE id = 1")
		return err
	}, options)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stopConsumer := context.WithCancel(ctx)
	finished := make(chan error, 1)
	go func() { finished <- consumer.Run(runCtx) }()
	t.Cleanup(func() {
		stopConsumer()
		consumer.Close()
		select {
		case <-finished:
		case <-time.After(10 * time.Second):
			t.Error("consumer did not stop")
		}
	})
	waitForOffset(t, ctx, client, options.GroupID, topic, 2)
	var effects int
	if err := db.QueryRowContext(ctx, "SELECT total FROM test_effect WHERE id = 1").Scan(&effects); err != nil || effects != 1 {
		t.Fatalf("re-delivery duplicated a database effect: total=%d err=%v", effects, err)
	}

	// An unimplemented consumer must return an error and leave its offset and
	// SQL receipt uncommitted, even though the event is otherwise valid.
	options.GroupID = topic + "-unimplemented"
	options.ConsumerName = "unimplemented"
	unimplemented, err := NewKafkaConsumer(db, UnimplementedHandler, options)
	if err != nil {
		t.Fatal(err)
	}
	defer unimplemented.Close()
	if err := unimplemented.Run(ctx); !errors.Is(err, ErrHandlerNotImplemented) {
		t.Fatalf("unimplemented handler returned %v", err)
	}
	response, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
		GroupID: options.GroupID, Topics: map[string][]int{topic: {0}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, partition := range response.Topics[topic] {
		if partition.CommittedOffset > 0 {
			t.Fatal("unimplemented handler committed an offset")
		}
	}
	var receipts int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM platform_event_receipts WHERE consumer_name = 'unimplemented'").Scan(&receipts); err != nil || receipts != 0 {
		t.Fatalf("unimplemented handler recorded success: count=%d err=%v", receipts, err)
	}
}

func waitForOffset(t *testing.T, ctx context.Context, client *kafka.Client, group, topic string, offset int64) {
	t.Helper()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		response, err := client.OffsetFetch(ctx, &kafka.OffsetFetchRequest{
			GroupID: group, Topics: map[string][]int{topic: {0}},
		})
		if err == nil && response.Error == nil {
			for _, partition := range response.Topics[topic] {
				if partition.Error == nil && partition.CommittedOffset >= offset {
					return
				}
			}
		}
		select {
		case <-ctx.Done():
			t.Fatal("consumer offset did not advance before timeout")
		case <-ticker.C:
		}
	}
}
