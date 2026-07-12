package domain_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"trackflow/internal/domain"
)

func TestStatus_CanTransitionTo(t *testing.T) {
	tests := []struct {
		name string
		from domain.Status
		to   domain.Status
		want bool
	}{
		{"registered_to_picked_up", domain.StatusRegistered, domain.StatusPickedUp, true},
		{"registered_to_cancelled", domain.StatusRegistered, domain.StatusCancelled, true},
		{"registered_to_delivered_is_forbidden", domain.StatusRegistered, domain.StatusDelivered, false},
		{"registered_to_out_for_delivery_is_forbidden", domain.StatusRegistered, domain.StatusOutForDelivery, false},
		{"picked_up_to_in_transit", domain.StatusPickedUp, domain.StatusInTransit, true},
		{"picked_up_to_at_hub", domain.StatusPickedUp, domain.StatusAtHub, true},
		{"in_transit_to_at_hub", domain.StatusInTransit, domain.StatusAtHub, true},
		{"in_transit_checkpoint_self_loop", domain.StatusInTransit, domain.StatusInTransit, true},
		{"in_transit_to_out_for_delivery", domain.StatusInTransit, domain.StatusOutForDelivery, true},
		{"in_transit_back_to_picked_up_is_forbidden", domain.StatusInTransit, domain.StatusPickedUp, false},
		{"at_hub_back_to_in_transit", domain.StatusAtHub, domain.StatusInTransit, true},
		{"at_hub_to_out_for_delivery", domain.StatusAtHub, domain.StatusOutForDelivery, true},
		{"out_for_delivery_to_delivered", domain.StatusOutForDelivery, domain.StatusDelivered, true},
		{"failed_attempt_returns_to_hub", domain.StatusOutForDelivery, domain.StatusAtHub, true},
		{"delivered_is_terminal", domain.StatusDelivered, domain.StatusCancelled, false},
		{"cancelled_is_terminal", domain.StatusCancelled, domain.StatusPickedUp, false},
		{"in_transit_to_cancelled", domain.StatusInTransit, domain.StatusCancelled, true},
		{"out_for_delivery_to_cancelled", domain.StatusOutForDelivery, domain.StatusCancelled, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.from.CanTransitionTo(tt.to))
		})
	}
}

func TestStatus_IsTerminal(t *testing.T) {
	assert.True(t, domain.StatusDelivered.IsTerminal())
	assert.True(t, domain.StatusCancelled.IsTerminal())
	assert.False(t, domain.StatusRegistered.IsTerminal())
	assert.False(t, domain.StatusInTransit.IsTerminal())
}

func TestParseStatus(t *testing.T) {
	s, err := domain.ParseStatus("IN_TRANSIT")
	require.NoError(t, err)
	assert.Equal(t, domain.StatusInTransit, s)

	_, err = domain.ParseStatus("TELEPORTED")
	assert.Error(t, err)
}
