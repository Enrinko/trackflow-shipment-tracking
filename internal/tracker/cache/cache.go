// Package cache decorates the shipment repository with a Redis cache-aside
// layer for the hot read path (GET /shipments/{trackingNumber}).
//
// Consistency story: the consumer invalidates keys after every committed
// status change; the TTL is a safety net against missed invalidations. The
// cache is an optimization, never a dependency — any Redis failure falls
// through to PostgreSQL with a log line and a metric, not an error.
package cache

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"

	"trackflow/internal/domain"
	"trackflow/internal/tracker/app"
)

var requestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "trackflow_cache_requests_total",
	Help: "Shipment cache lookups by result.",
}, []string{"result"})

const keyPrefix = "trackflow:shipment:"

// CachedRepo implements app.Repository, delegating everything to the inner
// repository and caching GetByTrackingNumber. Event history is paginated and
// cold — caching it would add invalidation complexity for no measured win.
type CachedRepo struct {
	inner app.Repository
	rdb   *redis.Client
	ttl   time.Duration
	log   *slog.Logger
}

var _ app.Repository = (*CachedRepo)(nil)

func NewCachedRepo(inner app.Repository, rdb *redis.Client, ttl time.Duration, log *slog.Logger) *CachedRepo {
	return &CachedRepo{inner: inner, rdb: rdb, ttl: ttl, log: log}
}

func (c *CachedRepo) CreateShipment(ctx context.Context, s *domain.Shipment) error {
	// No cache priming: the first GET will fill it, and a registration burst
	// should not evict genuinely hot entries.
	return c.inner.CreateShipment(ctx, s)
}

func (c *CachedRepo) GetByTrackingNumber(ctx context.Context, trackingNumber string) (*domain.Shipment, error) {
	key := keyPrefix + trackingNumber

	payload, err := c.rdb.Get(ctx, key).Bytes()
	switch {
	case err == nil:
		var s domain.Shipment
		if unmarshalErr := json.Unmarshal(payload, &s); unmarshalErr == nil {
			requestsTotal.WithLabelValues("hit").Inc()
			return &s, nil
		}
		// Corrupted entry: treat as a miss and overwrite below.
		requestsTotal.WithLabelValues("corrupt").Inc()
	case errors.Is(err, redis.Nil):
		requestsTotal.WithLabelValues("miss").Inc()
	default:
		requestsTotal.WithLabelValues("error").Inc()
		c.log.Warn("cache read failed, falling back to database",
			slog.String("key", key), slog.Any("error", err))
	}

	shipment, err := c.inner.GetByTrackingNumber(ctx, trackingNumber)
	if err != nil {
		return nil, err
	}

	if payload, marshalErr := json.Marshal(shipment); marshalErr == nil {
		if setErr := c.rdb.Set(ctx, key, payload, c.ttl).Err(); setErr != nil {
			c.log.Warn("cache write failed", slog.String("key", key), slog.Any("error", setErr))
		}
	}
	return shipment, nil
}

func (c *CachedRepo) ListEvents(ctx context.Context, shipmentID uuid.UUID, limit int32, beforeID int64) ([]domain.EventRecord, int64, error) {
	return c.inner.ListEvents(ctx, shipmentID, limit, beforeID)
}

// Invalidate drops the cached state of the given shipments; called by the
// consumer after each committed batch.
func (c *CachedRepo) Invalidate(ctx context.Context, trackingNumbers []string) {
	if len(trackingNumbers) == 0 {
		return
	}
	keys := make([]string, len(trackingNumbers))
	for i, tn := range trackingNumbers {
		keys[i] = keyPrefix + tn
	}
	if err := c.rdb.Del(ctx, keys...).Err(); err != nil {
		requestsTotal.WithLabelValues("invalidate_error").Inc()
		c.log.Warn("cache invalidation failed; entries will expire by TTL",
			slog.Int("keys", len(keys)), slog.Any("error", err))
		return
	}
	requestsTotal.WithLabelValues("invalidated").Add(float64(len(keys)))
}
