// Package events provides durable event plumbing without domain handlers.
package events

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	SchemaVersion = 1
	MaxDataBytes  = 64 * 1024
)

var (
	ErrLeaseLost             = errors.New("outbox lease lost")
	ErrHandlerNotImplemented = errors.New("event handler not implemented")
	ErrEventIDConflict       = errors.New("event ID reused with different content")
)

// Envelope carries an immutable domain event. Sequence is assigned by the
// owning domain transaction, not by the transport or the outbox relay.
type Envelope struct {
	Version       int             `json:"version"`
	ID            string          `json:"id"`
	Type          string          `json:"type"`
	AggregateType string          `json:"aggregate_type"`
	AggregateID   string          `json:"aggregate_id"`
	Sequence      uint64          `json:"sequence"`
	OccurredAt    time.Time       `json:"occurred_at"`
	TraceID       string          `json:"trace_id,omitempty"`
	Data          json.RawMessage `json:"data"`
}

func (e Envelope) Validate() error {
	if e.Version != SchemaVersion {
		return fmt.Errorf("unsupported event version %d", e.Version)
	}
	for field, value := range map[string]string{
		"id": e.ID, "type": e.Type, "aggregate_type": e.AggregateType, "aggregate_id": e.AggregateID,
	} {
		if !validKey(value) {
			return fmt.Errorf("event %s must contain 1-128 ASCII letters, digits, dots, underscores, colons or hyphens", field)
		}
	}
	if e.Sequence == 0 || e.OccurredAt.IsZero() {
		return errors.New("event sequence and occurred_at are required")
	}
	if len(e.TraceID) > 64 {
		return errors.New("event trace ID is too long")
	}
	if len(e.Data) == 0 || len(e.Data) > MaxDataBytes || !json.Valid(e.Data) {
		return errors.New("event data must be valid JSON of at most 64 KiB")
	}
	return nil
}

func (e Envelope) Key() string {
	return e.AggregateType + ":" + e.AggregateID
}

func Encode(e Envelope) ([]byte, error) {
	if err := e.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(e)
}

func Decode(payload []byte) (Envelope, error) {
	var e Envelope
	if len(payload) > MaxDataBytes+4096 {
		return e, errors.New("event envelope exceeds size limit")
	}
	if err := json.Unmarshal(payload, &e); err != nil {
		return e, fmt.Errorf("decode event: %w", err)
	}
	return e, e.Validate()
}

func validKey(value string) bool {
	if len(value) == 0 || len(value) > 128 {
		return false
	}
	return strings.IndexFunc(value, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("._:-", r))
	}) == -1
}
