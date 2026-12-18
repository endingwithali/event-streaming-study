// Package events defines the event envelope shared by producers and
// (later) the ingestion gateway. Keep it versioned: every breaking change to
// the shape bumps SchemaVersion.
package events

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"time"
)

const CurrentSchemaVersion = "1"

// Envelope is the wrapper around every event that enters the pipeline.
// Field names are part of the wire contract; do not rename without bumping
// CurrentSchemaVersion.
type Envelope struct {
	ID            string          `json:"id"`
	Timestamp     time.Time       `json:"timestamp"`
	Source        string          `json:"source"`
	SchemaVersion string          `json:"schema_version"`
	Payload       json.RawMessage `json:"payload"`
}

// New builds an envelope with a fresh random ID and current UTC timestamp.
func New(source string, payload any) (Envelope, error) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return Envelope{}, err
	}
	id, err := newID()
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{
		ID:            id,
		Timestamp:     time.Now().UTC(),
		Source:        source,
		SchemaVersion: CurrentSchemaVersion,
		Payload:       raw,
	}, nil
}

func newID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}
