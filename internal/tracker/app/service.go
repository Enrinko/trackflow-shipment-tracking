// Package app holds the tracker's use cases. It owns orchestration and
// transaction boundaries; HTTP and SQL details live outside.
package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"trackflow/internal/domain"
)

// Repository is the persistence seam (implemented by storage.Repo, faked in
// unit tests).
type Repository interface {
	CreateShipment(ctx context.Context, s *domain.Shipment) error
	GetByTrackingNumber(ctx context.Context, trackingNumber string) (*domain.Shipment, error)
	ListEvents(ctx context.Context, shipmentID uuid.UUID, limit int32, beforeID int64) ([]domain.EventRecord, int64, error)
}

// Service implements the tracker's read-side use cases.
type Service struct {
	repo Repository
	now  func() time.Time
}

// Option configures a Service.
type Option func(*Service)

// WithClock injects a deterministic clock for tests.
func WithClock(now func() time.Time) Option {
	return func(s *Service) { s.now = now }
}

func NewService(repo Repository, opts ...Option) *Service {
	s := &Service{repo: repo, now: time.Now}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// registerAttempts bounds retries on generated-tracking-number collisions.
// With a 32^10 space one retry is already paranoia; three is a hard stop
// that turns a broken RNG into a loud error instead of an infinite loop.
const registerAttempts = 3

// RegisterShipment creates a shipment with a fresh tracking number.
func (s *Service) RegisterShipment(ctx context.Context, origin, destination string) (*domain.Shipment, error) {
	for range registerAttempts {
		shipment, err := domain.NewShipment(origin, destination, s.now().UTC())
		if err != nil {
			return nil, err
		}
		err = s.repo.CreateShipment(ctx, shipment)
		if errors.Is(err, domain.ErrDuplicateTrackingNumber) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("registering shipment: %w", err)
		}
		return shipment, nil
	}
	return nil, fmt.Errorf("allocating tracking number: %d collisions in a row", registerAttempts)
}

// GetShipment returns the current state of a shipment by tracking number.
func (s *Service) GetShipment(ctx context.Context, trackingNumber string) (*domain.Shipment, error) {
	if err := domain.ValidateTrackingNumber(trackingNumber); err != nil {
		return nil, domain.NewValidationError("tracking_number", err.Error())
	}
	return s.repo.GetByTrackingNumber(ctx, trackingNumber)
}

// ListEvents returns one page of a shipment's event history.
func (s *Service) ListEvents(ctx context.Context, trackingNumber string, limit int32, beforeID int64) ([]domain.EventRecord, int64, error) {
	if err := domain.ValidateTrackingNumber(trackingNumber); err != nil {
		return nil, 0, domain.NewValidationError("tracking_number", err.Error())
	}
	shipment, err := s.repo.GetByTrackingNumber(ctx, trackingNumber)
	if err != nil {
		return nil, 0, err
	}
	return s.repo.ListEvents(ctx, shipment.ID, limit, beforeID)
}
