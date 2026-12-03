package main

import (
	"encoding/json"
	"testing"

	"github.com/edamasop/messaging"
)

func TestExtractEvent(t *testing.T) {
	envelope := messaging.Event{
		ID:   "evt-1",
		Type: "payment.successful",
		Data: json.RawMessage(`{"order_id":42}`),
	}
	envelopeBytes, _ := json.Marshal(envelope)

	tests := []struct {
		name    string
		value   []byte
		wantID  string
		wantErr bool
	}{
		{
			name:   "original event is used when present",
			value:  mustJSON(messaging.DLQMessage{OriginalEvent: envelope}),
			wantID: "evt-1",
		},
		{
			name:   "raw envelope fallback",
			value:  mustJSON(messaging.DLQMessage{RawMessage: envelopeBytes}),
			wantID: "evt-1",
		},
		{
			name:    "invalid DLQ message",
			value:   []byte(`not-json`),
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			event, err := extractEvent(tt.value)
			if (err != nil) != tt.wantErr {
				t.Fatalf("error mismatch: %v", err)
			}
			if tt.wantErr {
				return
			}
			if event.ID != tt.wantID {
				t.Fatalf("id: got %q want %q", event.ID, tt.wantID)
			}
		})
	}
}

func mustJSON(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}
