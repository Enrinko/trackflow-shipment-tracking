package domain_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"trackflow/internal/domain"
)

func at(hour int) time.Time {
	return time.Date(2026, 7, 12, hour, 0, 0, 0, time.UTC)
}

func eventAt(typ domain.EventType, occurred time.Time) domain.TrackingEvent {
	e := validEvent()
	e.Type = typ
	e.OccurredAt = occurred
	return e
}

func TestNewShipment(t *testing.T) {
	s, err := domain.NewShipment("Moscow", "Kazan", at(9))
	require.NoError(t, err)

	assert.Equal(t, domain.StatusRegistered, s.Status)
	assert.NoError(t, domain.ValidateTrackingNumber(s.TrackingNumber))
	assert.NotEqual(t, s.ID.String(), "00000000-0000-0000-0000-000000000000")
	assert.Equal(t, "Moscow", s.Origin)
	assert.Equal(t, "Kazan", s.Destination)
	assert.Nil(t, s.LastEventAt)
}

func TestNewShipment_Validation(t *testing.T) {
	tests := []struct {
		name        string
		origin      string
		destination string
		wantField   string
	}{
		{"empty_origin", "", "Kazan", "origin"},
		{"empty_destination", "Moscow", "", "destination"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := domain.NewShipment(tt.origin, tt.destination, at(9))
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantField)
		})
	}
}

func TestShipment_Apply(t *testing.T) {
	newShipment := func(t *testing.T) *domain.Shipment {
		t.Helper()
		s, err := domain.NewShipment("Moscow", "Kazan", at(8))
		require.NoError(t, err)
		return s
	}

	t.Run("valid_chain_advances_status", func(t *testing.T) {
		s := newShipment(t)

		require.Equal(t, domain.OutcomeApplied, s.Apply(eventAt(domain.EventPickedUp, at(9))))
		assert.Equal(t, domain.StatusPickedUp, s.Status)

		require.Equal(t, domain.OutcomeApplied, s.Apply(eventAt(domain.EventDeparted, at(10))))
		require.Equal(t, domain.OutcomeApplied, s.Apply(eventAt(domain.EventArrivedAtHub, at(11))))
		require.Equal(t, domain.OutcomeApplied, s.Apply(eventAt(domain.EventOutForDelivery, at(12))))
		require.Equal(t, domain.OutcomeApplied, s.Apply(eventAt(domain.EventDelivered, at(13))))

		assert.Equal(t, domain.StatusDelivered, s.Status)
		require.NotNil(t, s.LastEventAt)
		assert.Equal(t, at(13), *s.LastEventAt)
	})

	t.Run("out_of_order_event_does_not_regress_status", func(t *testing.T) {
		s := newShipment(t)
		require.Equal(t, domain.OutcomeApplied, s.Apply(eventAt(domain.EventPickedUp, at(9))))
		require.Equal(t, domain.OutcomeApplied, s.Apply(eventAt(domain.EventArrivedAtHub, at(11))))

		// A late-arriving DEPARTED scan from 10:00 must not move the clock back.
		outcome := s.Apply(eventAt(domain.EventDeparted, at(10)))

		assert.Equal(t, domain.OutcomeOutOfOrder, outcome)
		assert.Equal(t, domain.StatusAtHub, s.Status)
		assert.Equal(t, at(11), *s.LastEventAt)
	})

	t.Run("same_timestamp_is_not_out_of_order", func(t *testing.T) {
		s := newShipment(t)
		require.Equal(t, domain.OutcomeApplied, s.Apply(eventAt(domain.EventPickedUp, at(9))))

		outcome := s.Apply(eventAt(domain.EventDeparted, at(9)))

		assert.Equal(t, domain.OutcomeApplied, outcome)
		assert.Equal(t, domain.StatusInTransit, s.Status)
	})

	t.Run("invalid_transition_is_recorded_but_not_applied", func(t *testing.T) {
		s := newShipment(t)

		outcome := s.Apply(eventAt(domain.EventDelivered, at(9)))

		assert.Equal(t, domain.OutcomeInvalidTransition, outcome)
		assert.Equal(t, domain.StatusRegistered, s.Status)
		assert.Nil(t, s.LastEventAt)
	})

	t.Run("terminal_status_rejects_further_events", func(t *testing.T) {
		s := newShipment(t)
		require.Equal(t, domain.OutcomeApplied, s.Apply(eventAt(domain.EventCancelled, at(9))))

		outcome := s.Apply(eventAt(domain.EventPickedUp, at(10)))

		assert.Equal(t, domain.OutcomeInvalidTransition, outcome)
		assert.Equal(t, domain.StatusCancelled, s.Status)
	})

	t.Run("cancel_from_transit", func(t *testing.T) {
		s := newShipment(t)
		require.Equal(t, domain.OutcomeApplied, s.Apply(eventAt(domain.EventPickedUp, at(9))))
		require.Equal(t, domain.OutcomeApplied, s.Apply(eventAt(domain.EventDeparted, at(10))))

		require.Equal(t, domain.OutcomeApplied, s.Apply(eventAt(domain.EventCancelled, at(11))))
		assert.Equal(t, domain.StatusCancelled, s.Status)
	})
}

func TestNewTrackingNumber(t *testing.T) {
	t.Run("format", func(t *testing.T) {
		tn, err := domain.NewTrackingNumber()
		require.NoError(t, err)
		assert.NoError(t, domain.ValidateTrackingNumber(tn))
	})

	t.Run("no_collisions_in_a_small_sample", func(t *testing.T) {
		seen := make(map[string]struct{}, 1000)
		for range 1000 {
			tn, err := domain.NewTrackingNumber()
			require.NoError(t, err)
			_, dup := seen[tn]
			require.False(t, dup, "duplicate tracking number %s", tn)
			seen[tn] = struct{}{}
		}
	})
}

func TestValidateTrackingNumber(t *testing.T) {
	tests := []struct {
		name  string
		value string
		valid bool
	}{
		{"valid", "CF12345ABCDE", true},
		{"wrong_prefix", "XX12345ABCDE", false},
		{"too_short", "CF123", false},
		{"too_long", "CF12345ABCDE99", false},
		{"lowercase_rejected", "cf12345abcde", false},
		{"ambiguous_letter_O_rejected", "CFO2345ABCDE", false},
		{"empty", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := domain.ValidateTrackingNumber(tt.value)
			if tt.valid {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}
}
