package events

import (
	"context"
	"errors"
	"testing"
	"time"
)

type fakeOutbox struct {
	claims    []Claim
	renewErr  error
	completed int
	retried   int
	terminal  bool
	reason    string
}

func (s *fakeOutbox) Claim(context.Context, int, time.Duration) ([]Claim, error) {
	return s.claims, nil
}

func (s *fakeOutbox) Renew(context.Context, Claim, time.Duration) error { return s.renewErr }

func (s *fakeOutbox) Complete(context.Context, Claim) error {
	s.completed++
	return nil
}

func (s *fakeOutbox) Retry(_ context.Context, _ Claim, _ time.Duration, reason string, terminal bool) error {
	s.retried++
	s.terminal, s.reason = terminal, reason
	return nil
}

type fakePublisher struct {
	err      error
	requests int
}

func (p *fakePublisher) Publish(context.Context, Envelope) error {
	p.requests++
	return p.err
}

func eventClaim(t *testing.T) Claim {
	t.Helper()
	payload, err := Encode(testEvent())
	if err != nil {
		t.Fatal(err)
	}
	return Claim{RowID: 1, EventID: "event-001", Payload: payload, Token: "token", Attempts: 1}
}

func TestRelayOnlyCompletesAcknowledgedPublishes(t *testing.T) {
	store := &fakeOutbox{claims: []Claim{eventClaim(t)}}
	publisher := &fakePublisher{err: errors.New("broker unavailable")}
	relay, err := NewRelay(store, publisher, DefaultRelayOptions())
	if err != nil {
		t.Fatal(err)
	}
	count, err := relay.RunOnce(context.Background())
	if err == nil || count != 0 || store.completed != 0 || store.retried != 1 || store.terminal {
		t.Fatalf("failed publish was not retained for retry: count=%d err=%v store=%+v", count, err, store)
	}
	publisher.err = nil
	count, err = relay.RunOnce(context.Background())
	if err != nil || count != 1 || store.completed != 1 {
		t.Fatalf("acknowledged publish was not completed: count=%d err=%v", count, err)
	}
}

func TestRelayDoesNotPublishAfterLeaseLoss(t *testing.T) {
	store := &fakeOutbox{claims: []Claim{eventClaim(t)}, renewErr: ErrLeaseLost}
	publisher := &fakePublisher{}
	relay, err := NewRelay(store, publisher, DefaultRelayOptions())
	if err != nil {
		t.Fatal(err)
	}
	_, err = relay.RunOnce(context.Background())
	if !errors.Is(err, ErrLeaseLost) || publisher.requests != 0 || store.completed != 0 {
		t.Fatal("a stale owner must not publish or acknowledge the event")
	}
}

func TestRelayRetainsPoisonEventAsFailed(t *testing.T) {
	claim := eventClaim(t)
	claim.Payload = []byte(`{"version":99}`)
	store := &fakeOutbox{claims: []Claim{claim}}
	publisher := &fakePublisher{}
	relay, err := NewRelay(store, publisher, DefaultRelayOptions())
	if err != nil {
		t.Fatal(err)
	}
	_, err = relay.RunOnce(context.Background())
	if err == nil || !store.terminal || store.reason != "invalid_event" || publisher.requests != 0 || store.completed != 0 {
		t.Fatal("invalid data must stay retained for operator inspection")
	}
}

func TestRelayStopsOnCancellationWithoutCompletingClaims(t *testing.T) {
	store := &fakeOutbox{claims: []Claim{eventClaim(t)}}
	publisher := &fakePublisher{}
	relay, err := NewRelay(store, publisher, DefaultRelayOptions())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = relay.RunOnce(ctx)
	if !errors.Is(err, context.Canceled) || publisher.requests != 0 || store.completed != 0 {
		t.Fatal("cancelled work must remain recoverable after its lease expires")
	}
}
