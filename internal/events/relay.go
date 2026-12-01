package events

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type Publisher interface {
	Publish(context.Context, Envelope) error
}

type RelayOptions struct {
	BatchSize      int
	PollInterval   time.Duration
	LeaseDuration  time.Duration
	PublishTimeout time.Duration
	RetryBase      time.Duration
	RetryMax       time.Duration
	MaxAttempts    int
	OnError        func(error)
}

func DefaultRelayOptions() RelayOptions {
	return RelayOptions{
		BatchSize: 32, PollInterval: time.Second, LeaseDuration: time.Minute,
		PublishTimeout: 10 * time.Second, RetryBase: time.Second,
		RetryMax: 5 * time.Minute, MaxAttempts: 20,
	}
}

type Relay struct {
	store     OutboxStore
	publisher Publisher
	options   RelayOptions
}

func NewRelay(store OutboxStore, publisher Publisher, options RelayOptions) (*Relay, error) {
	if store == nil || publisher == nil {
		return nil, errors.New("outbox store and publisher are required")
	}
	if options.BatchSize < 1 || options.BatchSize > 1000 || options.PollInterval <= 0 ||
		options.PublishTimeout <= 0 || options.LeaseDuration <= 2*options.PublishTimeout ||
		options.LeaseDuration < time.Second || options.RetryBase <= 0 ||
		options.RetryMax < options.RetryBase || options.MaxAttempts < 1 {
		return nil, errors.New("invalid relay options")
	}
	return &Relay{store: store, publisher: publisher, options: options}, nil
}

func (r *Relay) Run(ctx context.Context) error {
	ticker := time.NewTicker(r.options.PollInterval)
	defer ticker.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		count, err := r.RunOnce(ctx)
		if err != nil && r.options.OnError != nil {
			r.options.OnError(err)
		}
		if count == r.options.BatchSize && err == nil {
			continue
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// RunOnce reports successfully acknowledged outbox rows. Publish errors leave
// rows retryable or retained as terminal failures; they never mark delivery.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	claims, err := r.store.Claim(ctx, r.options.BatchSize, r.options.LeaseDuration)
	if err != nil {
		return 0, err
	}
	completed := 0
	var failures []error
	for _, claim := range claims {
		if err := ctx.Err(); err != nil {
			return completed, errors.Join(append(failures, err)...)
		}
		if err := r.store.Renew(ctx, claim, r.options.LeaseDuration); err != nil {
			failures = append(failures, fmt.Errorf("renew event %s: %w", claim.EventID, err))
			continue
		}
		event, err := Decode(claim.Payload)
		if err == nil && event.ID != claim.EventID {
			err = ErrEventIDConflict
		}
		if err != nil {
			markErr := r.store.Retry(ctx, claim, 0, "invalid_event", true)
			failures = append(failures, errors.Join(fmt.Errorf("invalid event %s: %w", claim.EventID, err), markErr))
			continue
		}
		publishCtx, cancel := context.WithTimeout(ctx, r.options.PublishTimeout)
		err = r.publisher.Publish(publishCtx, event)
		cancel()
		if err != nil {
			markErr := r.store.Retry(ctx, claim, r.retryDelay(claim.Attempts), "publish_failed", claim.Attempts >= r.options.MaxAttempts)
			failures = append(failures, errors.Join(fmt.Errorf("publish event %s: %w", claim.EventID, err), markErr))
			continue
		}
		if err := r.store.Complete(ctx, claim); err != nil {
			failures = append(failures, fmt.Errorf("complete event %s: %w", claim.EventID, err))
			continue
		}
		completed++
	}
	return completed, errors.Join(failures...)
}

func (r *Relay) retryDelay(attempt int) time.Duration {
	delay := r.options.RetryBase
	for i := 1; i < attempt; i++ {
		if delay >= r.options.RetryMax/2 {
			return r.options.RetryMax
		}
		delay *= 2
	}
	return delay
}
