//go:build integration

package cache_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"trackflow/internal/domain"
	"trackflow/internal/tracker/cache"
)

// countingRepo tracks how often the database would have been hit.
type countingRepo struct {
	shipment *domain.Shipment
	getCalls int
}

func (r *countingRepo) CreateShipment(context.Context, *domain.Shipment) error { return nil }

func (r *countingRepo) GetByTrackingNumber(_ context.Context, tn string) (*domain.Shipment, error) {
	r.getCalls++
	if r.shipment == nil || r.shipment.TrackingNumber != tn {
		return nil, domain.ErrShipmentNotFound
	}
	// Return a copy: the cache must not alias repository memory.
	s := *r.shipment
	return &s, nil
}

func (r *countingRepo) ListEvents(context.Context, uuid.UUID, int32, int64) ([]domain.EventRecord, int64, error) {
	return nil, 0, nil
}

func newRedisClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	require.NotEmpty(t, addr, "REDIS_ADDR is required for integration tests")
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func sampleShipment() *domain.Shipment {
	tn, _ := domain.NewTrackingNumber()
	now := time.Now().UTC().Truncate(time.Second)
	return &domain.Shipment{
		ID:             uuid.New(),
		TrackingNumber: tn,
		Origin:         "Moscow",
		Destination:    "Kazan",
		Status:         domain.StatusInTransit,
		LastEventAt:    &now,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
}

func discard() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestCachedRepo_MissThenHit(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := &countingRepo{shipment: sampleShipment()}
	cached := cache.NewCachedRepo(repo, newRedisClient(t), time.Minute, discard())
	tn := repo.shipment.TrackingNumber

	first, err := cached.GetByTrackingNumber(ctx, tn)
	require.NoError(t, err)
	second, err := cached.GetByTrackingNumber(ctx, tn)
	require.NoError(t, err)

	assert.Equal(t, 1, repo.getCalls, "second read must come from cache")
	assert.Equal(t, first.TrackingNumber, second.TrackingNumber)
	assert.Equal(t, first.Status, second.Status)
	require.NotNil(t, second.LastEventAt)
	assert.True(t, first.LastEventAt.Equal(*second.LastEventAt))
}

func TestCachedRepo_InvalidateForcesFreshRead(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := &countingRepo{shipment: sampleShipment()}
	cached := cache.NewCachedRepo(repo, newRedisClient(t), time.Minute, discard())
	tn := repo.shipment.TrackingNumber

	_, err := cached.GetByTrackingNumber(ctx, tn)
	require.NoError(t, err)

	// Consumer applied an event: status changed, cache invalidated.
	repo.shipment.Status = domain.StatusDelivered
	cached.Invalidate(ctx, []string{tn})

	got, err := cached.GetByTrackingNumber(ctx, tn)
	require.NoError(t, err)
	assert.Equal(t, domain.StatusDelivered, got.Status)
	assert.Equal(t, 2, repo.getCalls)
}

func TestCachedRepo_NotFoundIsNotCached(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := &countingRepo{}
	cached := cache.NewCachedRepo(repo, newRedisClient(t), time.Minute, discard())

	_, err := cached.GetByTrackingNumber(ctx, "CFZZZZZZZZZ2")
	assert.ErrorIs(t, err, domain.ErrShipmentNotFound)
	_, err = cached.GetByTrackingNumber(ctx, "CFZZZZZZZZZ2")
	assert.ErrorIs(t, err, domain.ErrShipmentNotFound)
	assert.Equal(t, 2, repo.getCalls)
}

func TestCachedRepo_RedisDownFallsThroughToRepo(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	repo := &countingRepo{shipment: sampleShipment()}
	// Port 6390 is deliberately closed: every cache operation fails.
	deadRedis := redis.NewClient(&redis.Options{
		Addr:         "127.0.0.1:6390",
		DialTimeout:  100 * time.Millisecond,
		ReadTimeout:  100 * time.Millisecond,
		WriteTimeout: 100 * time.Millisecond,
	})
	t.Cleanup(func() { _ = deadRedis.Close() })
	cached := cache.NewCachedRepo(repo, deadRedis, time.Minute, discard())

	got, err := cached.GetByTrackingNumber(ctx, repo.shipment.TrackingNumber)

	require.NoError(t, err, "cache outage must not break reads")
	assert.Equal(t, repo.shipment.TrackingNumber, got.TrackingNumber)
	assert.Equal(t, 1, repo.getCalls)
}
