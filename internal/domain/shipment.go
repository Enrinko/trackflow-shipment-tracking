package domain

import (
	"time"

	"github.com/google/uuid"
)

// ApplyOutcome tells what a tracking event did to a shipment. Events are
// always persisted for the audit trail; the outcome only decides whether the
// materialized status moved. The consumer exports these as metrics.
type ApplyOutcome string

const (
	// OutcomeApplied — the event advanced the shipment status.
	OutcomeApplied ApplyOutcome = "applied"
	// OutcomeOutOfOrder — the event is older than the last applied one and
	// must not regress the status (checked before transition validity).
	OutcomeOutOfOrder ApplyOutcome = "out_of_order"
	// OutcomeInvalidTransition — the state machine forbids this move
	// (including any event after a terminal status).
	OutcomeInvalidTransition ApplyOutcome = "invalid_transition"
)

// Shipment is the aggregate root: all status changes go through Apply so the
// state machine and ordering rules cannot be bypassed.
type Shipment struct {
	ID             uuid.UUID
	TrackingNumber string
	Origin         string
	Destination    string
	Status         Status
	LastEventAt    *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

const maxEndpointLen = 255

// NewShipment registers a new shipment in REGISTERED status with a freshly
// generated tracking number. Uniqueness is ultimately guaranteed by the
// database constraint; the caller retries on the (astronomically rare) clash.
func NewShipment(origin, destination string, now time.Time) (*Shipment, error) {
	verr := &ValidationError{}
	if origin == "" {
		verr.add("origin", "must not be empty")
	} else if len(origin) > maxEndpointLen {
		verr.add("origin", "must be at most 255 characters")
	}
	if destination == "" {
		verr.add("destination", "must not be empty")
	} else if len(destination) > maxEndpointLen {
		verr.add("destination", "must be at most 255 characters")
	}
	if err := verr.errOrNil(); err != nil {
		return nil, err
	}

	tn, err := NewTrackingNumber()
	if err != nil {
		return nil, err
	}
	return &Shipment{
		ID:             uuid.New(),
		TrackingNumber: tn,
		Origin:         origin,
		Destination:    destination,
		Status:         StatusRegistered,
		CreatedAt:      now,
		UpdatedAt:      now,
	}, nil
}

// Apply advances the shipment according to the event, enforcing ordering
// first and transition validity second. Same-timestamp events are allowed:
// two scans within one second must not be dropped.
func (s *Shipment) Apply(e TrackingEvent) ApplyOutcome {
	if s.LastEventAt != nil && e.OccurredAt.Before(*s.LastEventAt) {
		return OutcomeOutOfOrder
	}
	target := e.Type.TargetStatus()
	if !s.Status.CanTransitionTo(target) {
		return OutcomeInvalidTransition
	}
	s.Status = target
	occurred := e.OccurredAt
	s.LastEventAt = &occurred
	return OutcomeApplied
}
