package domain

import (
	"time"

	"github.com/google/uuid"
)

// EventRecord is a persisted audit-trail entry: what happened, when it
// happened in the real world (occurred_at), when we learned about it
// (recorded_at), and whether it moved the shipment status (applied).
type EventRecord struct {
	EventID    uuid.UUID
	Type       EventType
	Location   string
	OccurredAt time.Time
	Applied    bool
	RecordedAt time.Time
}
