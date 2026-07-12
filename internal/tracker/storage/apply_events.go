package storage

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"trackflow/internal/domain"
)

// ApplyStats summarizes what one batch did; the consumer turns it into
// metrics and cache invalidations.
type ApplyStats struct {
	Applied           int
	OutOfOrder        int
	InvalidTransition int
	Duplicates        int
	UnknownShipments  int
	// ChangedTrackingNumbers lists shipments whose materialized status (or
	// timeline) moved — exactly the cache keys that must be invalidated.
	ChangedTrackingNumbers []string
}

// ApplyEvents processes one consumer batch in a single transaction:
//
//  1. Lock the affected shipments (FOR UPDATE) — safe under concurrent
//     consumers.
//  2. Drop events already recorded (UNIQUE event_id — the idempotency
//     backstop behind the broker's dedup window).
//  3. Re-order by occurred_at per shipment and run each event through the
//     domain state machine; every event lands in the audit trail with its
//     applied verdict.
//  4. Bulk-insert history via unnest (one statement per batch, not per row)
//     and update the changed shipments.
//
// Ack happens only after commit; a failure keeps messages redeliverable.
func (r *Repo) ApplyEvents(ctx context.Context, events []domain.TrackingEvent) (ApplyStats, error) {
	var stats ApplyStats
	if len(events) == 0 {
		return stats, nil
	}
	now := time.Now().UTC()

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return stats, fmt.Errorf("beginning transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	shipments, err := lockShipments(ctx, tx, events)
	if err != nil {
		return stats, err
	}
	existing, err := existingEventIDs(ctx, tx, events)
	if err != nil {
		return stats, err
	}

	// Stable sort by occurrence time restores per-shipment causality inside
	// the batch regardless of arrival interleaving.
	ordered := make([]domain.TrackingEvent, len(events))
	copy(ordered, events)
	sort.SliceStable(ordered, func(i, j int) bool {
		return ordered[i].OccurredAt.Before(ordered[j].OccurredAt)
	})

	ins := insertColumns{recordedAt: now}
	changed := make(map[uuid.UUID]*domain.Shipment)
	seen := make(map[uuid.UUID]struct{}, len(ordered))

	for _, event := range ordered {
		if _, dup := existing[event.EventID]; dup {
			stats.Duplicates++
			continue
		}
		if _, dup := seen[event.EventID]; dup {
			stats.Duplicates++
			continue
		}
		seen[event.EventID] = struct{}{}

		shipment, ok := shipments[event.TrackingNumber]
		if !ok {
			stats.UnknownShipments++
			continue
		}

		outcome := shipment.Apply(event)
		switch outcome {
		case domain.OutcomeApplied:
			stats.Applied++
			shipment.UpdatedAt = now
			changed[shipment.ID] = shipment
		case domain.OutcomeOutOfOrder:
			stats.OutOfOrder++
		case domain.OutcomeInvalidTransition:
			stats.InvalidTransition++
		}
		ins.add(event, shipment.ID, outcome == domain.OutcomeApplied)
	}

	if err := ins.flush(ctx, tx); err != nil {
		return stats, err
	}
	if err := updateShipments(ctx, tx, changed); err != nil {
		return stats, err
	}
	if err := tx.Commit(ctx); err != nil {
		return stats, fmt.Errorf("committing batch: %w", err)
	}

	stats.ChangedTrackingNumbers = make([]string, 0, len(changed))
	for _, s := range changed {
		stats.ChangedTrackingNumbers = append(stats.ChangedTrackingNumbers, s.TrackingNumber)
	}
	sort.Strings(stats.ChangedTrackingNumbers)
	return stats, nil
}

func lockShipments(ctx context.Context, tx pgx.Tx, events []domain.TrackingEvent) (map[string]*domain.Shipment, error) {
	numbers := make([]string, 0, len(events))
	dedup := make(map[string]struct{}, len(events))
	for _, e := range events {
		if _, ok := dedup[e.TrackingNumber]; !ok {
			dedup[e.TrackingNumber] = struct{}{}
			numbers = append(numbers, e.TrackingNumber)
		}
	}

	rows, err := tx.Query(ctx, `
		SELECT id, tracking_number, origin, destination, status,
		       last_event_at, created_at, updated_at
		FROM shipments
		WHERE tracking_number = ANY($1)
		FOR UPDATE`, numbers)
	if err != nil {
		return nil, fmt.Errorf("locking shipments: %w", err)
	}
	defer rows.Close()

	shipments := make(map[string]*domain.Shipment, len(numbers))
	for rows.Next() {
		s, err := scanShipment(rows)
		if err != nil {
			return nil, err
		}
		shipments[s.TrackingNumber] = s
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating shipments: %w", err)
	}
	return shipments, nil
}

func existingEventIDs(ctx context.Context, tx pgx.Tx, events []domain.TrackingEvent) (map[uuid.UUID]struct{}, error) {
	ids := make([]uuid.UUID, 0, len(events))
	for _, e := range events {
		ids = append(ids, e.EventID)
	}
	rows, err := tx.Query(ctx,
		`SELECT event_id FROM tracking_events WHERE event_id = ANY($1)`, ids)
	if err != nil {
		return nil, fmt.Errorf("checking duplicates: %w", err)
	}
	defer rows.Close()

	existing := make(map[uuid.UUID]struct{})
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scanning duplicate id: %w", err)
		}
		existing[id] = struct{}{}
	}
	return existing, rows.Err()
}

// insertColumns accumulates parallel arrays for a single unnest INSERT.
type insertColumns struct {
	recordedAt  time.Time
	eventIDs    []uuid.UUID
	shipmentIDs []uuid.UUID
	types       []string
	locations   []string
	occurredAts []time.Time
	applieds    []bool
}

func (c *insertColumns) add(e domain.TrackingEvent, shipmentID uuid.UUID, applied bool) {
	c.eventIDs = append(c.eventIDs, e.EventID)
	c.shipmentIDs = append(c.shipmentIDs, shipmentID)
	c.types = append(c.types, string(e.Type))
	c.locations = append(c.locations, e.Location)
	c.occurredAts = append(c.occurredAts, e.OccurredAt)
	c.applieds = append(c.applieds, applied)
}

func (c *insertColumns) flush(ctx context.Context, tx pgx.Tx) error {
	if len(c.eventIDs) == 0 {
		return nil
	}
	// ON CONFLICT DO NOTHING is belt-and-braces: the pre-check above already
	// filtered duplicates, but a concurrent consumer could have inserted the
	// same event between our check and this insert.
	_, err := tx.Exec(ctx, `
		INSERT INTO tracking_events
			(event_id, shipment_id, type, location, occurred_at, applied, recorded_at)
		SELECT u.event_id, u.shipment_id, u.type, u.location, u.occurred_at, u.applied, $7
		FROM unnest($1::uuid[], $2::uuid[], $3::text[], $4::text[], $5::timestamptz[], $6::boolean[])
			AS u(event_id, shipment_id, type, location, occurred_at, applied)
		ON CONFLICT (event_id) DO NOTHING`,
		c.eventIDs, c.shipmentIDs, c.types, c.locations, c.occurredAts, c.applieds, c.recordedAt)
	if err != nil {
		return fmt.Errorf("inserting events: %w", err)
	}
	return nil
}

func updateShipments(ctx context.Context, tx pgx.Tx, changed map[uuid.UUID]*domain.Shipment) error {
	if len(changed) == 0 {
		return nil
	}
	batch := &pgx.Batch{}
	for _, s := range changed {
		batch.Queue(`
			UPDATE shipments
			SET status = $1, last_event_at = $2, updated_at = $3
			WHERE id = $4`,
			string(s.Status), s.LastEventAt, s.UpdatedAt, s.ID)
	}
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("updating shipments: %w", err)
	}
	return nil
}
