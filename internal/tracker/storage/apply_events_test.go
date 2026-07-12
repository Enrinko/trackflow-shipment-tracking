//go:build integration

package storage_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"trackflow/internal/domain"
)

func trackedEvent(tn string, typ domain.EventType, occurredAt time.Time) domain.TrackingEvent {
	return domain.TrackingEvent{
		EventID:        uuid.New(),
		TrackingNumber: tn,
		Type:           typ,
		Location:       "hub",
		OccurredAt:     occurredAt,
	}
}

func shipmentStatus(t *testing.T, tn string) domain.Status {
	t.Helper()
	s, err := repo.GetByTrackingNumber(context.Background(), tn)
	require.NoError(t, err)
	return s.Status
}

func TestApplyEvents_HappyPathAdvancesStatusAndWritesHistory(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newPersistedShipment(t)
	base := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Microsecond)

	stats, err := repo.ApplyEvents(ctx, []domain.TrackingEvent{
		trackedEvent(s.TrackingNumber, domain.EventPickedUp, base),
		trackedEvent(s.TrackingNumber, domain.EventDeparted, base.Add(10*time.Minute)),
		trackedEvent(s.TrackingNumber, domain.EventArrivedAtHub, base.Add(20*time.Minute)),
	})

	require.NoError(t, err)
	assert.Equal(t, 3, stats.Applied)
	assert.Equal(t, []string{s.TrackingNumber}, stats.ChangedTrackingNumbers)
	assert.Equal(t, domain.StatusAtHub, shipmentStatus(t, s.TrackingNumber))

	events, _, err := repo.ListEvents(ctx, s.ID, 10, 0)
	require.NoError(t, err)
	require.Len(t, events, 3)
	for _, e := range events {
		assert.True(t, e.Applied)
	}
}

func TestApplyEvents_RedeliveryIsIdempotent(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newPersistedShipment(t)
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)

	batch := []domain.TrackingEvent{
		trackedEvent(s.TrackingNumber, domain.EventPickedUp, base),
		trackedEvent(s.TrackingNumber, domain.EventDeparted, base.Add(time.Minute)),
	}

	first, err := repo.ApplyEvents(ctx, batch)
	require.NoError(t, err)
	require.Equal(t, 2, first.Applied)

	// The broker redelivers the same batch (at-least-once).
	second, err := repo.ApplyEvents(ctx, batch)
	require.NoError(t, err)

	assert.Equal(t, 0, second.Applied)
	assert.Equal(t, 2, second.Duplicates)
	assert.Empty(t, second.ChangedTrackingNumbers)
	assert.Equal(t, domain.StatusInTransit, shipmentStatus(t, s.TrackingNumber))

	events, _, err := repo.ListEvents(ctx, s.ID, 10, 0)
	require.NoError(t, err)
	assert.Len(t, events, 2, "history must not grow on redelivery")
}

func TestApplyEvents_DuplicateInsideOneBatch(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newPersistedShipment(t)
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)

	e := trackedEvent(s.TrackingNumber, domain.EventPickedUp, base)
	stats, err := repo.ApplyEvents(ctx, []domain.TrackingEvent{e, e})

	require.NoError(t, err)
	assert.Equal(t, 1, stats.Applied)
	assert.Equal(t, 1, stats.Duplicates)
}

func TestApplyEvents_OutOfOrderRecordedButNotApplied(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newPersistedShipment(t)
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)

	_, err := repo.ApplyEvents(ctx, []domain.TrackingEvent{
		trackedEvent(s.TrackingNumber, domain.EventPickedUp, base),
		trackedEvent(s.TrackingNumber, domain.EventArrivedAtHub, base.Add(30*time.Minute)),
	})
	require.NoError(t, err)

	// A DEPARTED scan from 15 minutes ago arrives late.
	stats, err := repo.ApplyEvents(ctx, []domain.TrackingEvent{
		trackedEvent(s.TrackingNumber, domain.EventDeparted, base.Add(15*time.Minute)),
	})
	require.NoError(t, err)

	assert.Equal(t, 1, stats.OutOfOrder)
	assert.Zero(t, stats.Applied)
	assert.Equal(t, domain.StatusAtHub, shipmentStatus(t, s.TrackingNumber))

	events, _, err := repo.ListEvents(ctx, s.ID, 10, 0)
	require.NoError(t, err)
	require.Len(t, events, 3, "late event still lands in the audit trail")
	assert.False(t, events[0].Applied)
}

func TestApplyEvents_InvalidTransitionRecordedButNotApplied(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newPersistedShipment(t)

	stats, err := repo.ApplyEvents(ctx, []domain.TrackingEvent{
		trackedEvent(s.TrackingNumber, domain.EventDelivered, time.Now().UTC()),
	})
	require.NoError(t, err)

	assert.Equal(t, 1, stats.InvalidTransition)
	assert.Equal(t, domain.StatusRegistered, shipmentStatus(t, s.TrackingNumber))

	events, _, err := repo.ListEvents(ctx, s.ID, 10, 0)
	require.NoError(t, err)
	require.Len(t, events, 1)
	assert.False(t, events[0].Applied)
}

func TestApplyEvents_UnknownShipmentSkipped(t *testing.T) {
	t.Parallel()
	s := newPersistedShipment(t)
	now := time.Now().UTC()

	stats, err := repo.ApplyEvents(context.Background(), []domain.TrackingEvent{
		trackedEvent("CFUNKN0WN999", domain.EventPickedUp, now),
		trackedEvent(s.TrackingNumber, domain.EventPickedUp, now),
	})

	require.NoError(t, err)
	assert.Equal(t, 1, stats.UnknownShipments)
	assert.Equal(t, 1, stats.Applied)
}

func TestApplyEvents_MixedBatchAcrossShipments(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s1 := newPersistedShipment(t)
	s2 := newPersistedShipment(t)
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)

	// Events arrive interleaved and unordered; per-shipment ordering is
	// restored by occurred_at before applying.
	stats, err := repo.ApplyEvents(ctx, []domain.TrackingEvent{
		trackedEvent(s2.TrackingNumber, domain.EventDeparted, base.Add(10*time.Minute)),
		trackedEvent(s1.TrackingNumber, domain.EventPickedUp, base),
		trackedEvent(s2.TrackingNumber, domain.EventPickedUp, base),
	})

	require.NoError(t, err)
	assert.Equal(t, 3, stats.Applied)
	assert.ElementsMatch(t, []string{s1.TrackingNumber, s2.TrackingNumber}, stats.ChangedTrackingNumbers)
	assert.Equal(t, domain.StatusPickedUp, shipmentStatus(t, s1.TrackingNumber))
	assert.Equal(t, domain.StatusInTransit, shipmentStatus(t, s2.TrackingNumber))
}

func TestApplyEvents_EmptyBatchIsNoop(t *testing.T) {
	t.Parallel()
	stats, err := repo.ApplyEvents(context.Background(), nil)
	require.NoError(t, err)
	assert.Zero(t, stats.Applied)
}
