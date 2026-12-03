package messaging

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"time"
)

// Event is the wire envelope shared by every producer and consumer.
//
// ID is the stable event identity used by inbox deduplication. CorrelationID
// is the business correlation (for example order-42); CausationID is the ID of
// the event that caused this one. Both are optional for legacy messages.
type Event struct {
	ID            string          `json:"id,omitempty"`
	Type          string          `json:"type"`
	Version       int             `json:"version,omitempty"`
	OccurredAt    time.Time       `json:"occurred_at,omitempty"`
	CorrelationID string          `json:"correlation_id,omitempty"`
	CausationID   string          `json:"causation_id,omitempty"`
	Data          json.RawMessage `json:"data"`
}

// NewEventID returns a random 128-bit identifier suitable for the event
// envelope. It uses crypto/rand so IDs are globally unique without a central
// sequence.
func NewEventID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		// crypto/rand failure is practically fatal; a timestamp still gives a
		// usable, non-empty identifier for the audit trail.
		return "evt-" + time.Now().UTC().Format("20060102T150405.000000000")
	}

	return hex.EncodeToString(buf[:])
}
