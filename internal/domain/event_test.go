package domain_test

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"trackflow/internal/domain"
)

func validEvent() domain.TrackingEvent {
	return domain.TrackingEvent{
		EventID:        uuid.New(),
		TrackingNumber: "CF12345ABCDE",
		Type:           domain.EventDeparted,
		Location:       "Moscow hub",
		OccurredAt:     time.Date(2026, 7, 12, 10, 0, 0, 0, time.UTC),
	}
}

func TestEventType_TargetStatus(t *testing.T) {
	tests := []struct {
		event  domain.EventType
		target domain.Status
	}{
		{domain.EventPickedUp, domain.StatusPickedUp},
		{domain.EventDeparted, domain.StatusInTransit},
		{domain.EventArrivedAtHub, domain.StatusAtHub},
		{domain.EventOutForDelivery, domain.StatusOutForDelivery},
		{domain.EventDelivered, domain.StatusDelivered},
		{domain.EventCancelled, domain.StatusCancelled},
	}
	for _, tt := range tests {
		t.Run(string(tt.event), func(t *testing.T) {
			assert.Equal(t, tt.target, tt.event.TargetStatus())
		})
	}
}

func TestParseEventType(t *testing.T) {
	et, err := domain.ParseEventType("ARRIVED_AT_HUB")
	require.NoError(t, err)
	assert.Equal(t, domain.EventArrivedAtHub, et)

	_, err = domain.ParseEventType("WARPED")
	assert.Error(t, err)
}

func TestTrackingEvent_Validate(t *testing.T) {
	now := time.Date(2026, 7, 12, 12, 0, 0, 0, time.UTC)

	t.Run("valid_event_passes", func(t *testing.T) {
		assert.NoError(t, validEvent().Validate(now))
	})

	t.Run("zero_event_id_rejected", func(t *testing.T) {
		e := validEvent()
		e.EventID = uuid.Nil
		err := e.Validate(now)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "event_id")
	})

	t.Run("malformed_tracking_number_rejected", func(t *testing.T) {
		e := validEvent()
		e.TrackingNumber = "XY-not-valid"
		err := e.Validate(now)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "tracking_number")
	})

	t.Run("unknown_type_rejected", func(t *testing.T) {
		e := validEvent()
		e.Type = domain.EventType("WARPED")
		err := e.Validate(now)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "type")
	})

	t.Run("zero_occurred_at_rejected", func(t *testing.T) {
		e := validEvent()
		e.OccurredAt = time.Time{}
		err := e.Validate(now)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "occurred_at")
	})

	t.Run("occurred_at_far_in_future_rejected", func(t *testing.T) {
		e := validEvent()
		e.OccurredAt = now.Add(time.Hour)
		err := e.Validate(now)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "occurred_at")
	})

	t.Run("small_clock_skew_tolerated", func(t *testing.T) {
		e := validEvent()
		e.OccurredAt = now.Add(2 * time.Minute)
		assert.NoError(t, e.Validate(now))
	})

	t.Run("oversized_location_rejected", func(t *testing.T) {
		e := validEvent()
		e.Location = strings.Repeat("x", 256)
		err := e.Validate(now)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "location")
	})

	t.Run("validation_error_reports_all_fields", func(t *testing.T) {
		e := domain.TrackingEvent{}
		err := e.Validate(now)
		require.Error(t, err)
		var verr *domain.ValidationError
		require.ErrorAs(t, err, &verr)
		assert.GreaterOrEqual(t, len(verr.Fields), 3)
	})
}
