//go:build integration

package storage_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"trackflow/internal/domain"
	"trackflow/internal/tracker/storage"
)

var (
	pool *pgxpool.Pool
	repo *storage.Repo
)

func TestMain(m *testing.M) {
	url := os.Getenv("DATABASE_URL")
	if url == "" {
		panic("DATABASE_URL is required for integration tests (run via docker compose tools)")
	}
	if err := storage.Migrate(url); err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var err error
	pool, err = storage.Connect(ctx, url)
	if err != nil {
		panic(err)
	}
	repo = storage.NewRepo(pool)
	code := m.Run()
	pool.Close()
	os.Exit(code)
}

func newPersistedShipment(t *testing.T) *domain.Shipment {
	t.Helper()
	s, err := domain.NewShipment("Moscow", "Kazan", time.Now().UTC().Truncate(time.Microsecond))
	require.NoError(t, err)
	require.NoError(t, repo.CreateShipment(context.Background(), s))
	return s
}

func TestCreateAndGetShipment_Roundtrip(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	created := newPersistedShipment(t)

	got, err := repo.GetByTrackingNumber(ctx, created.TrackingNumber)
	require.NoError(t, err)

	assert.Equal(t, created.ID, got.ID)
	assert.Equal(t, created.TrackingNumber, got.TrackingNumber)
	assert.Equal(t, domain.StatusRegistered, got.Status)
	assert.Equal(t, "Moscow", got.Origin)
	assert.Equal(t, "Kazan", got.Destination)
	assert.Nil(t, got.LastEventAt)
	assert.WithinDuration(t, created.CreatedAt, got.CreatedAt, time.Millisecond)
}

func TestCreateShipment_DuplicateTrackingNumber(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	first := newPersistedShipment(t)

	second, err := domain.NewShipment("Perm", "Tula", time.Now().UTC())
	require.NoError(t, err)
	second.TrackingNumber = first.TrackingNumber

	err = repo.CreateShipment(ctx, second)
	assert.ErrorIs(t, err, domain.ErrDuplicateTrackingNumber)
}

func TestGetByTrackingNumber_NotFound(t *testing.T) {
	t.Parallel()
	_, err := repo.GetByTrackingNumber(context.Background(), "CFZZZZZZZZZZ")
	assert.ErrorIs(t, err, domain.ErrShipmentNotFound)
}

func insertEvent(t *testing.T, shipmentID uuid.UUID, typ domain.EventType, occurredAt time.Time, applied bool) uuid.UUID {
	t.Helper()
	eventID := uuid.New()
	_, err := pool.Exec(context.Background(),
		`INSERT INTO tracking_events (event_id, shipment_id, type, location, occurred_at, applied, recorded_at)
		 VALUES ($1, $2, $3, $4, $5, $6, now())`,
		eventID, shipmentID, string(typ), "test location", occurredAt, applied)
	require.NoError(t, err)
	return eventID
}

func TestListEvents_PaginationNewestFirst(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	s := newPersistedShipment(t)

	base := time.Now().UTC().Add(-time.Hour)
	var ids []uuid.UUID
	types := []domain.EventType{
		domain.EventPickedUp, domain.EventDeparted, domain.EventArrivedAtHub,
		domain.EventOutForDelivery, domain.EventDelivered,
	}
	for i, typ := range types {
		ids = append(ids, insertEvent(t, s.ID, typ, base.Add(time.Duration(i)*time.Minute), true))
	}

	// First page: two newest events.
	page1, cursor1, err := repo.ListEvents(ctx, s.ID, 2, 0)
	require.NoError(t, err)
	require.Len(t, page1, 2)
	assert.Equal(t, ids[4], page1[0].EventID)
	assert.Equal(t, ids[3], page1[1].EventID)
	require.NotZero(t, cursor1)

	// Second page continues where the first ended.
	page2, cursor2, err := repo.ListEvents(ctx, s.ID, 2, cursor1)
	require.NoError(t, err)
	require.Len(t, page2, 2)
	assert.Equal(t, ids[2], page2[0].EventID)
	assert.Equal(t, ids[1], page2[1].EventID)
	require.NotZero(t, cursor2)

	// Last page is short and reports no further cursor.
	page3, cursor3, err := repo.ListEvents(ctx, s.ID, 2, cursor2)
	require.NoError(t, err)
	require.Len(t, page3, 1)
	assert.Equal(t, ids[0], page3[0].EventID)
	assert.Zero(t, cursor3)

	assert.Equal(t, "test location", page1[0].Location)
	assert.True(t, page1[0].Applied)
}

func TestListEvents_EmptyHistory(t *testing.T) {
	t.Parallel()
	s := newPersistedShipment(t)

	events, cursor, err := repo.ListEvents(context.Background(), s.ID, 20, 0)
	require.NoError(t, err)
	assert.Empty(t, events)
	assert.Zero(t, cursor)
}
