package events

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func testEvent() Envelope {
	return Envelope{
		Version: SchemaVersion, ID: "event-001", Type: "example.changed.v1",
		AggregateType: "example", AggregateID: "aggregate-001", Sequence: 1,
		OccurredAt: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), Data: json.RawMessage(`{"reference":"example-001"}`),
	}
}

func TestEnvelopeRoundTrip(t *testing.T) {
	original := testEvent()
	payload, err := Encode(original)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := Decode(payload)
	if err != nil {
		t.Fatal(err)
	}
	if restored.ID != original.ID || restored.Key() != "example:aggregate-001" || restored.Sequence != original.Sequence {
		t.Fatalf("event identity changed: %#v", restored)
	}
}

func TestEnvelopeRejectsInvalidPayloads(t *testing.T) {
	tests := []struct {
		name   string
		change func(*Envelope)
	}{
		{"unknown version", func(e *Envelope) { e.Version = 2 }},
		{"empty ID", func(e *Envelope) { e.ID = "" }},
		{"invalid aggregate key", func(e *Envelope) { e.AggregateID = "contains spaces" }},
		{"missing sequence", func(e *Envelope) { e.Sequence = 0 }},
		{"missing time", func(e *Envelope) { e.OccurredAt = time.Time{} }},
		{"invalid JSON", func(e *Envelope) { e.Data = json.RawMessage(`{"broken"`) }},
		{"oversized payload", func(e *Envelope) { e.Data = json.RawMessage(`"` + strings.Repeat("a", MaxDataBytes) + `"`) }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			event := testEvent()
			test.change(&event)
			if _, err := Encode(event); err == nil {
				t.Fatal("expected invalid event to be rejected")
			}
		})
	}
}
