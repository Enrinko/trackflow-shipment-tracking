package app_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"trackflow/internal/domain"
	"trackflow/internal/tracker/app"
)

// fakeRepo is a hand-written fake: simpler to read than generated mocks and
// good enough for the service's behavior.
type fakeRepo struct {
	shipments      map[string]*domain.Shipment
	createErrs     []error // popped on each CreateShipment call
	createCalls    int
	events         []domain.EventRecord
	listEventsErr  error
	lastListLimit  int32
	lastListBefore int64
}

func newFakeRepo() *fakeRepo {
	return &fakeRepo{shipments: map[string]*domain.Shipment{}}
}

func (f *fakeRepo) CreateShipment(_ context.Context, s *domain.Shipment) error {
	f.createCalls++
	if len(f.createErrs) > 0 {
		err := f.createErrs[0]
		f.createErrs = f.createErrs[1:]
		if err != nil {
			return err
		}
	}
	f.shipments[s.TrackingNumber] = s
	return nil
}

func (f *fakeRepo) GetByTrackingNumber(_ context.Context, tn string) (*domain.Shipment, error) {
	s, ok := f.shipments[tn]
	if !ok {
		return nil, domain.ErrShipmentNotFound
	}
	return s, nil
}

func (f *fakeRepo) ListEvents(_ context.Context, _ uuid.UUID, limit int32, beforeID int64) ([]domain.EventRecord, int64, error) {
	f.lastListLimit = limit
	f.lastListBefore = beforeID
	if f.listEventsErr != nil {
		return nil, 0, f.listEventsErr
	}
	return f.events, 0, nil
}

func fixedNow() time.Time {
	return time.Date(2026, 7, 12, 12, 0, 0, 0, time.UTC)
}

func TestRegisterShipment_HappyPath(t *testing.T) {
	repo := newFakeRepo()
	svc := app.NewService(repo, app.WithClock(fixedNow))

	s, err := svc.RegisterShipment(context.Background(), "Moscow", "Kazan")
	require.NoError(t, err)

	assert.Equal(t, domain.StatusRegistered, s.Status)
	assert.NoError(t, domain.ValidateTrackingNumber(s.TrackingNumber))
	assert.Equal(t, fixedNow(), s.CreatedAt)
	assert.Len(t, repo.shipments, 1)
}

func TestRegisterShipment_ValidationErrorPassesThrough(t *testing.T) {
	svc := app.NewService(newFakeRepo())

	_, err := svc.RegisterShipment(context.Background(), "", "Kazan")

	var verr *domain.ValidationError
	require.ErrorAs(t, err, &verr)
	assert.Equal(t, "origin", verr.Fields[0].Field)
}

func TestRegisterShipment_RetriesOnTrackingNumberCollision(t *testing.T) {
	repo := newFakeRepo()
	repo.createErrs = []error{domain.ErrDuplicateTrackingNumber}
	svc := app.NewService(repo)

	s, err := svc.RegisterShipment(context.Background(), "Moscow", "Kazan")

	require.NoError(t, err)
	assert.Equal(t, 2, repo.createCalls)
	assert.NotNil(t, s)
}

func TestRegisterShipment_GivesUpAfterRepeatedCollisions(t *testing.T) {
	repo := newFakeRepo()
	repo.createErrs = []error{
		domain.ErrDuplicateTrackingNumber,
		domain.ErrDuplicateTrackingNumber,
		domain.ErrDuplicateTrackingNumber,
	}
	svc := app.NewService(repo)

	_, err := svc.RegisterShipment(context.Background(), "Moscow", "Kazan")

	require.Error(t, err)
	assert.Equal(t, 3, repo.createCalls)
}

func TestRegisterShipment_InfrastructureErrorWrapped(t *testing.T) {
	repo := newFakeRepo()
	sentinel := errors.New("connection refused")
	repo.createErrs = []error{sentinel}
	svc := app.NewService(repo)

	_, err := svc.RegisterShipment(context.Background(), "Moscow", "Kazan")
	assert.ErrorIs(t, err, sentinel)
}

func TestGetShipment_InvalidTrackingNumberRejectedBeforeRepo(t *testing.T) {
	svc := app.NewService(newFakeRepo())

	_, err := svc.GetShipment(context.Background(), "not-a-number")

	var verr *domain.ValidationError
	require.ErrorAs(t, err, &verr)
	assert.Equal(t, "tracking_number", verr.Fields[0].Field)
}

func TestGetShipment_NotFound(t *testing.T) {
	svc := app.NewService(newFakeRepo())

	_, err := svc.GetShipment(context.Background(), "CF12345ABCDE")
	assert.ErrorIs(t, err, domain.ErrShipmentNotFound)
}

func TestListEvents_ResolvesShipmentAndForwardsPaging(t *testing.T) {
	repo := newFakeRepo()
	svc := app.NewService(repo, app.WithClock(fixedNow))
	s, err := svc.RegisterShipment(context.Background(), "Moscow", "Kazan")
	require.NoError(t, err)
	repo.events = []domain.EventRecord{{EventID: uuid.New(), Type: domain.EventPickedUp}}

	events, next, err := svc.ListEvents(context.Background(), s.TrackingNumber, 10, 42)

	require.NoError(t, err)
	assert.Len(t, events, 1)
	assert.Zero(t, next)
	assert.Equal(t, int32(10), repo.lastListLimit)
	assert.Equal(t, int64(42), repo.lastListBefore)
}

func TestListEvents_UnknownShipment(t *testing.T) {
	svc := app.NewService(newFakeRepo())

	_, _, err := svc.ListEvents(context.Background(), "CF12345ABCDE", 10, 0)
	assert.ErrorIs(t, err, domain.ErrShipmentNotFound)
}
