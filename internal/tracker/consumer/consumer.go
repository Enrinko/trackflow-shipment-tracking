// Package consumer pulls tracking events from JetStream in batches and
// applies them to storage. At-least-once + idempotent apply = effectively
// exactly-once materialization.
package consumer

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"trackflow/internal/domain"
	"trackflow/internal/eventstream"
	"trackflow/internal/tracker/storage"
)

// Fetcher is the narrow slice of jetstream.Consumer the loop needs.
type Fetcher interface {
	Fetch(batch int, opts ...jetstream.FetchOpt) (jetstream.MessageBatch, error)
}

// Applier persists a batch of events (storage.Repo in production).
type Applier interface {
	ApplyEvents(ctx context.Context, events []domain.TrackingEvent) (storage.ApplyStats, error)
}

// Invalidator drops stale cache entries after a successful apply.
type Invalidator interface {
	Invalidate(ctx context.Context, trackingNumbers []string)
}

var (
	eventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "trackflow_consumer_events_total",
		Help: "Events processed by the consumer, by outcome.",
	}, []string{"outcome"})
	batchApplySeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "trackflow_consumer_batch_apply_seconds",
		Help:    "Latency of applying one batch to storage.",
		Buckets: prometheus.DefBuckets,
	})
)

// Options tunes the batch loop.
type Options struct {
	// BatchSize caps how many events one fetch may return.
	BatchSize int
	// BatchWait is how long a fetch waits for the batch to fill before
	// processing whatever arrived. Bounds both latency and shutdown time.
	BatchWait time.Duration
}

// Consumer runs the pull loop.
type Consumer struct {
	fetcher     Fetcher
	applier     Applier
	invalidator Invalidator
	log         *slog.Logger
	opts        Options
}

func New(f Fetcher, a Applier, i Invalidator, log *slog.Logger, opts Options) *Consumer {
	return &Consumer{fetcher: f, applier: a, invalidator: i, log: log, opts: opts}
}

// nakDelay spaces out redeliveries after a failed apply so a struggling
// database is not hammered by instant retries.
const nakDelay = 2 * time.Second

// Run processes batches until the context is cancelled.
func (c *Consumer) Run(ctx context.Context) error {
	c.log.Info("consumer started",
		slog.Int("batch_size", c.opts.BatchSize),
		slog.Duration("batch_wait", c.opts.BatchWait))
	for {
		if ctx.Err() != nil {
			c.log.Info("consumer stopped")
			return nil //nolint:nilerr // cancellation is the normal stop signal, not a failure
		}
		if err := c.ProcessOnce(ctx); err != nil {
			// Fetch-level failures (broker restart etc.): log and retry with
			// a small pause; JetStream redelivers anything unacknowledged.
			c.log.Warn("fetch failed, retrying", slog.Any("error", err))
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
}

// ProcessOnce fetches and processes a single batch. Exposed for tests.
func (c *Consumer) ProcessOnce(ctx context.Context) error {
	batch, err := c.fetcher.Fetch(c.opts.BatchSize, jetstream.FetchMaxWait(c.opts.BatchWait))
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil //nolint:nilerr // graceful shutdown: cancellation is not a failure
		}
		return err
	}

	var (
		msgs   []jetstream.Msg
		events []domain.TrackingEvent
	)
	for msg := range batch.Messages() {
		event, err := eventstream.Decode(msg.Data())
		if err != nil {
			// Poison message: it will never decode better on redelivery.
			c.log.Error("terminating undecodable message", slog.Any("error", err))
			eventsTotal.WithLabelValues("poison").Inc()
			if termErr := msg.TermWithReason("undecodable payload"); termErr != nil {
				c.log.Warn("terminating message", slog.Any("error", termErr))
			}
			continue
		}
		msgs = append(msgs, msg)
		events = append(events, event)
	}
	if batchErr := batch.Error(); batchErr != nil && !errors.Is(batchErr, context.DeadlineExceeded) {
		c.log.Warn("batch completed with error", slog.Any("error", batchErr))
	}
	if len(events) == 0 {
		return nil
	}

	start := time.Now()
	stats, err := c.applier.ApplyEvents(ctx, events)
	batchApplySeconds.Observe(time.Since(start).Seconds())
	if err != nil {
		c.log.Error("applying batch failed, scheduling redelivery",
			slog.Int("events", len(events)), slog.Any("error", err))
		for _, msg := range msgs {
			if nakErr := msg.NakWithDelay(nakDelay); nakErr != nil {
				c.log.Warn("nak failed", slog.Any("error", nakErr))
			}
		}
		return nil
	}

	// Ack strictly after the transaction committed: a crash between commit
	// and ack causes redelivery, which the dedup layers absorb.
	for _, msg := range msgs {
		if ackErr := msg.Ack(); ackErr != nil {
			c.log.Warn("ack failed", slog.Any("error", ackErr))
		}
	}

	if len(stats.ChangedTrackingNumbers) > 0 {
		c.invalidator.Invalidate(ctx, stats.ChangedTrackingNumbers)
	}

	c.observe(stats)
	c.log.Debug("batch applied",
		slog.Int("applied", stats.Applied),
		slog.Int("duplicates", stats.Duplicates),
		slog.Int("out_of_order", stats.OutOfOrder),
		slog.Int("invalid_transition", stats.InvalidTransition),
		slog.Int("unknown_shipments", stats.UnknownShipments))
	return nil
}

func (c *Consumer) observe(stats storage.ApplyStats) {
	eventsTotal.WithLabelValues("applied").Add(float64(stats.Applied))
	eventsTotal.WithLabelValues("out_of_order").Add(float64(stats.OutOfOrder))
	eventsTotal.WithLabelValues("invalid_transition").Add(float64(stats.InvalidTransition))
	eventsTotal.WithLabelValues("duplicate").Add(float64(stats.Duplicates))
	eventsTotal.WithLabelValues("unknown_shipment").Add(float64(stats.UnknownShipments))
}
