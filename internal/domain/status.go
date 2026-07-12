package domain

import "fmt"

// Status is the lifecycle state of a shipment. The transition graph below is
// the single source of truth for what a shipment may do next; both the REST
// layer and the event consumer rely on it.
type Status string

const (
	StatusRegistered     Status = "REGISTERED"
	StatusPickedUp       Status = "PICKED_UP"
	StatusInTransit      Status = "IN_TRANSIT"
	StatusAtHub          Status = "AT_HUB"
	StatusOutForDelivery Status = "OUT_FOR_DELIVERY"
	StatusDelivered      Status = "DELIVERED"
	StatusCancelled      Status = "CANCELLED"
)

// transitions is the shipment state machine. IN_TRANSIT allows a self-loop:
// checkpoint scans between hubs refresh the timeline without changing state.
// A failed delivery attempt legitimately returns the parcel to the hub.
var transitions = map[Status][]Status{
	StatusRegistered:     {StatusPickedUp, StatusCancelled},
	StatusPickedUp:       {StatusInTransit, StatusAtHub, StatusCancelled},
	StatusInTransit:      {StatusInTransit, StatusAtHub, StatusOutForDelivery, StatusCancelled},
	StatusAtHub:          {StatusInTransit, StatusOutForDelivery, StatusCancelled},
	StatusOutForDelivery: {StatusDelivered, StatusAtHub, StatusCancelled},
	StatusDelivered:      {},
	StatusCancelled:      {},
}

// CanTransitionTo reports whether the state machine allows moving to next.
func (s Status) CanTransitionTo(next Status) bool {
	for _, allowed := range transitions[s] {
		if allowed == next {
			return true
		}
	}
	return false
}

// IsTerminal reports whether no further transitions are possible.
func (s Status) IsTerminal() bool {
	return len(transitions[s]) == 0
}

// ParseStatus converts external input into a known Status.
func ParseStatus(raw string) (Status, error) {
	s := Status(raw)
	if _, ok := transitions[s]; !ok {
		return "", fmt.Errorf("unknown shipment status %q", raw)
	}
	return s, nil
}
