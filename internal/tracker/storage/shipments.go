package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"trackflow/internal/domain"
)

// Repo persists shipments and their event history. It accepts and returns
// domain types; SQL details never leak upward.
type Repo struct {
	pool *pgxpool.Pool
}

func NewRepo(pool *pgxpool.Pool) *Repo {
	return &Repo{pool: pool}
}

const uniqueViolation = "23505"

func isUniqueViolation(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == uniqueViolation && pgErr.ConstraintName == constraint
}

// CreateShipment inserts a freshly registered shipment.
func (r *Repo) CreateShipment(ctx context.Context, s *domain.Shipment) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO shipments (id, tracking_number, origin, destination, status,
		                       last_event_at, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		s.ID, s.TrackingNumber, s.Origin, s.Destination, string(s.Status),
		s.LastEventAt, s.CreatedAt, s.UpdatedAt)
	if isUniqueViolation(err, "shipments_tracking_number_key") {
		return domain.ErrDuplicateTrackingNumber
	}
	if err != nil {
		return fmt.Errorf("inserting shipment: %w", err)
	}
	return nil
}

// GetByTrackingNumber loads one shipment by its public identifier.
func (r *Repo) GetByTrackingNumber(ctx context.Context, trackingNumber string) (*domain.Shipment, error) {
	return scanShipment(r.pool.QueryRow(ctx, `
		SELECT id, tracking_number, origin, destination, status,
		       last_event_at, created_at, updated_at
		FROM shipments
		WHERE tracking_number = $1`, trackingNumber))
}

func scanShipment(row pgx.Row) (*domain.Shipment, error) {
	var (
		s      domain.Shipment
		status string
	)
	err := row.Scan(&s.ID, &s.TrackingNumber, &s.Origin, &s.Destination, &status,
		&s.LastEventAt, &s.CreatedAt, &s.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrShipmentNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("scanning shipment: %w", err)
	}
	parsed, err := domain.ParseStatus(status)
	if err != nil {
		return nil, fmt.Errorf("stored shipment %s: %w", s.TrackingNumber, err)
	}
	s.Status = parsed
	return &s, nil
}

// ListEvents returns one page of a shipment's history, newest first.
// beforeID = 0 means "from the top"; the returned cursor is 0 on the last
// page. Cursor pagination stays correct while new events keep arriving —
// OFFSET would drift.
func (r *Repo) ListEvents(ctx context.Context, shipmentID uuid.UUID, limit int32, beforeID int64) ([]domain.EventRecord, int64, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, event_id, type, location, occurred_at, applied, recorded_at
		FROM tracking_events
		WHERE shipment_id = $1 AND ($2::bigint = 0 OR id < $2)
		ORDER BY id DESC
		LIMIT $3`, shipmentID, beforeID, limit)
	if err != nil {
		return nil, 0, fmt.Errorf("querying events: %w", err)
	}
	defer rows.Close()

	events := make([]domain.EventRecord, 0, limit)
	var lastID int64
	for rows.Next() {
		var (
			rec domain.EventRecord
			typ string
		)
		if err := rows.Scan(&lastID, &rec.EventID, &typ, &rec.Location,
			&rec.OccurredAt, &rec.Applied, &rec.RecordedAt); err != nil {
			return nil, 0, fmt.Errorf("scanning event: %w", err)
		}
		parsed, err := domain.ParseEventType(typ)
		if err != nil {
			return nil, 0, fmt.Errorf("stored event %s: %w", rec.EventID, err)
		}
		rec.Type = parsed
		events = append(events, rec)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterating events: %w", err)
	}

	var next int64
	if int32(len(events)) == limit {
		next = lastID
	}
	return events, next, nil
}
