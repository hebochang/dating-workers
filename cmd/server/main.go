package main

import (
	"context"
	"errors"

	"github.com/99xiangqin/dating-shared/chatstore"
	"github.com/99xiangqin/dating-shared/config"
	"github.com/99xiangqin/dating-shared/dependencies"
	"github.com/99xiangqin/dating-shared/service"
	"github.com/99xiangqin/dating-workers/internal/chatprojector"
	"github.com/99xiangqin/dating-workers/internal/events"
	"github.com/zeromicro/go-zero/core/logx"
	"github.com/zeromicro/go-zero/core/proc"
)

func main() {
	service.Run([]string{"worker"}, prepare)
}

func prepare(c config.Config, clients *dependencies.Clients) (service.Process, error) {
	if c.Worker.Enabled && c.Worker.Kind == "chat-projector" {
		ctx, cancel := context.WithCancel(context.Background())
		store, err := chatstore.Open(ctx)
		if err != nil {
			cancel()
			return service.Process{}, err
		}
		proc.AddWrapUpListener(cancel)
		return service.Process{
			Start: func() error { return chatprojector.Run(ctx, store, clients) },
			Close: func() { cancel(); store.Close() },
		}, nil
	}
	process := service.Process{Start: func() error { return runWorker(c, clients) }}
	if c.Worker.Enabled {
		process.Check = func(ctx context.Context) error {
			rows, err := clients.DB.QueryContext(ctx, "SELECT event_id FROM platform_outbox LIMIT 0")
			if err != nil {
				return err
			}
			return rows.Close()
		}
	}
	return process, nil
}

func runWorker(c config.Config, clients *dependencies.Clients) error {
	if err := c.ServiceConf.SetUp(); err != nil {
		return err
	}
	if !c.Worker.Enabled {
		logx.Infof("worker %s paused by configuration", c.Worker.Kind)
		wait := proc.AddShutdownListener(func() {})
		wait()
		return nil
	}
	publisher, err := events.NewKafkaPublisher(c.Dependencies.Kafka.Brokers, c.Dependencies.Kafka.Topic, events.WithKafkaTransport(clients.KafkaTransport))
	if err != nil {
		return err
	}
	defer publisher.Close()
	opts := events.DefaultRelayOptions()
	opts.OnError = func(error) { logx.Error("outbox pass failed; check database, broker and retained rows") }
	relay, err := events.NewRelay(events.NewSQLStore(clients.DB), publisher, opts)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	proc.AddWrapUpListener(cancel)
	if err := relay.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
