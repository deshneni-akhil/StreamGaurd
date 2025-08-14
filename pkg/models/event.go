package models

import (
	"time"

	"github.com/google/uuid"
)

// Event represents a single event in the system
type Event struct {
	ID        string                 `json:"id"`
	Source    string                 `json:"source"`
	Timestamp time.Time              `json:"timestamp"`
	Type      string                 `json:"type"`
	Data      map[string]interface{} `json:"data"`
}

// NewEvent creates a new event with a generated ID
func NewEvent(source, eventType string, data map[string]interface{}) *Event {
	return &Event{
		ID:        uuid.New().String(),
		Source:    source,
		Timestamp: time.Now().UTC(),
		Type:      eventType,
		Data:      data,
	}
}

// RedactedEvent is an event with PII removed/redacted
type RedactedEvent struct {
	Event
	RedactedFields []string `json:"redacted_fields,omitempty"`
}

// EventBatch represents a batch of events for processing
type EventBatch struct {
	Events    []*Event `json:"events"`
	BatchID   string   `json:"batch_id"`
	CreatedAt time.Time `json:"created_at"`
}

// NewEventBatch creates a new batch of events
func NewEventBatch(events []*Event) *EventBatch {
	return &EventBatch{
		Events:    events,
		BatchID:   uuid.New().String(),
		CreatedAt: time.Now().UTC(),
	}
}
