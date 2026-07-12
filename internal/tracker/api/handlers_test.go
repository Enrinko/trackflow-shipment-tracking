package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"trackflow/internal/domain"
	"trackflow/internal/tracker/api"
)

type fakeService struct {
	registerFn   func(ctx context.Context, origin, destination string) (*domain.Shipment, error)
	getFn        func(ctx context.Context, tn string) (*domain.Shipment, error)
	listEventsFn func(ctx context.Context, tn string, limit int32, beforeID int64) ([]domain.EventRecord, int64, error)
}

func (f *fakeService) RegisterShipment(ctx context.Context, origin, destination string) (*domain.Shipment, error) {
	return f.registerFn(ctx, origin, destination)
}

func (f *fakeService) GetShipment(ctx context.Context, tn string) (*domain.Shipment, error) {
	return f.getFn(ctx, tn)
}

func (f *fakeService) ListEvents(ctx context.Context, tn string, limit int32, beforeID int64) ([]domain.EventRecord, int64, error) {
	return f.listEventsFn(ctx, tn, limit, beforeID)
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func sampleShipment() *domain.Shipment {
	created := time.Date(2026, 7, 12, 9, 0, 0, 0, time.UTC)
	return &domain.Shipment{
		ID:             uuid.MustParse("0198c0de-0000-7000-8000-000000000001"),
		TrackingNumber: "CF12345ABCDE",
		Origin:         "Moscow",
		Destination:    "Kazan",
		Status:         domain.StatusRegistered,
		CreatedAt:      created,
		UpdatedAt:      created,
	}
}

func doRequest(t *testing.T, svc api.Service, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	var reader io.Reader
	if body != "" {
		reader = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, target, reader)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	rec := httptest.NewRecorder()
	api.NewRouter(svc, discardLogger()).ServeHTTP(rec, req)
	return rec
}

func decodeError(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var payload struct {
		Error map[string]any `json:"error"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &payload))
	require.NotNil(t, payload.Error, "expected error envelope, got %s", rec.Body.String())
	return payload.Error
}

func TestRegisterShipment_Created(t *testing.T) {
	svc := &fakeService{
		registerFn: func(_ context.Context, origin, destination string) (*domain.Shipment, error) {
			require.Equal(t, "Moscow", origin)
			require.Equal(t, "Kazan", destination)
			return sampleShipment(), nil
		},
	}

	rec := doRequest(t, svc, http.MethodPost, "/api/v1/shipments",
		`{"origin":"Moscow","destination":"Kazan"}`)

	require.Equal(t, http.StatusCreated, rec.Code)
	assert.Equal(t, "/api/v1/shipments/CF12345ABCDE", rec.Header().Get("Location"))
	assert.Equal(t, "application/json; charset=utf-8", rec.Header().Get("Content-Type"))

	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Equal(t, "CF12345ABCDE", body["tracking_number"])
	assert.Equal(t, "REGISTERED", body["status"])
	assert.Nil(t, body["last_event_at"])
}

func TestRegisterShipment_ValidationErrorEnvelope(t *testing.T) {
	svc := &fakeService{
		registerFn: func(context.Context, string, string) (*domain.Shipment, error) {
			return nil, &domain.ValidationError{Fields: []domain.FieldError{
				{Field: "origin", Message: "must not be empty"},
			}}
		},
	}

	rec := doRequest(t, svc, http.MethodPost, "/api/v1/shipments", `{"origin":"","destination":"Kazan"}`)

	require.Equal(t, http.StatusBadRequest, rec.Code)
	errBody := decodeError(t, rec)
	assert.Equal(t, "validation_failed", errBody["code"])
	fields, ok := errBody["fields"].([]any)
	require.True(t, ok)
	require.Len(t, fields, 1)
}

func TestRegisterShipment_MalformedJSON(t *testing.T) {
	svc := &fakeService{}

	rec := doRequest(t, svc, http.MethodPost, "/api/v1/shipments", `{"origin": `)

	require.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Equal(t, "bad_request", decodeError(t, rec)["code"])
}

func TestRegisterShipment_UnknownFieldRejected(t *testing.T) {
	svc := &fakeService{}

	rec := doRequest(t, svc, http.MethodPost, "/api/v1/shipments",
		`{"origin":"Moscow","destination":"Kazan","priority":"high"}`)

	require.Equal(t, http.StatusBadRequest, rec.Code)
	assert.Equal(t, "bad_request", decodeError(t, rec)["code"])
}

func TestGetShipment_OK(t *testing.T) {
	shipment := sampleShipment()
	last := time.Date(2026, 7, 12, 11, 0, 0, 0, time.UTC)
	shipment.Status = domain.StatusInTransit
	shipment.LastEventAt = &last

	svc := &fakeService{
		getFn: func(_ context.Context, tn string) (*domain.Shipment, error) {
			require.Equal(t, "CF12345ABCDE", tn)
			return shipment, nil
		},
	}

	rec := doRequest(t, svc, http.MethodGet, "/api/v1/shipments/CF12345ABCDE", "")

	require.Equal(t, http.StatusOK, rec.Code)
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Equal(t, "IN_TRANSIT", body["status"])
	assert.Equal(t, "2026-07-12T11:00:00Z", body["last_event_at"])
}

func TestGetShipment_NotFound(t *testing.T) {
	svc := &fakeService{
		getFn: func(context.Context, string) (*domain.Shipment, error) {
			return nil, domain.ErrShipmentNotFound
		},
	}

	rec := doRequest(t, svc, http.MethodGet, "/api/v1/shipments/CFZZZZZZZZZZ", "")

	require.Equal(t, http.StatusNotFound, rec.Code)
	assert.Equal(t, "not_found", decodeError(t, rec)["code"])
}

func TestGetShipment_InternalErrorHidesDetails(t *testing.T) {
	svc := &fakeService{
		getFn: func(context.Context, string) (*domain.Shipment, error) {
			return nil, errors.New("pq: connection reset by peer")
		},
	}

	rec := doRequest(t, svc, http.MethodGet, "/api/v1/shipments/CF12345ABCDE", "")

	require.Equal(t, http.StatusInternalServerError, rec.Code)
	errBody := decodeError(t, rec)
	assert.Equal(t, "internal", errBody["code"])
	assert.NotContains(t, rec.Body.String(), "connection reset")
}

func TestListEvents_OKWithCursor(t *testing.T) {
	eventID := uuid.MustParse("0198c0de-0000-7000-8000-0000000000aa")
	svc := &fakeService{
		listEventsFn: func(_ context.Context, tn string, limit int32, beforeID int64) ([]domain.EventRecord, int64, error) {
			require.Equal(t, "CF12345ABCDE", tn)
			require.Equal(t, int32(2), limit)
			require.Equal(t, int64(99), beforeID)
			return []domain.EventRecord{{
				EventID:    eventID,
				Type:       domain.EventDeparted,
				Location:   "Moscow hub",
				OccurredAt: time.Date(2026, 7, 12, 10, 0, 0, 0, time.UTC),
				Applied:    true,
				RecordedAt: time.Date(2026, 7, 12, 10, 0, 5, 0, time.UTC),
			}}, 17, nil
		},
	}

	rec := doRequest(t, svc, http.MethodGet, "/api/v1/shipments/CF12345ABCDE/events?limit=2&cursor=99", "")

	require.Equal(t, http.StatusOK, rec.Code)
	var body struct {
		Data []map[string]any `json:"data"`
		Next *int64           `json:"next_cursor"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	require.Len(t, body.Data, 1)
	assert.Equal(t, "DEPARTED", body.Data[0]["type"])
	assert.Equal(t, true, body.Data[0]["applied"])
	require.NotNil(t, body.Next)
	assert.Equal(t, int64(17), *body.Next)
}

func TestListEvents_LastPageHasNullCursor(t *testing.T) {
	svc := &fakeService{
		listEventsFn: func(context.Context, string, int32, int64) ([]domain.EventRecord, int64, error) {
			return nil, 0, nil
		},
	}

	rec := doRequest(t, svc, http.MethodGet, "/api/v1/shipments/CF12345ABCDE/events", "")

	require.Equal(t, http.StatusOK, rec.Code)
	var body map[string]any
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &body))
	assert.Nil(t, body["next_cursor"])
	data, ok := body["data"].([]any)
	require.True(t, ok, "data must be [] even when empty")
	assert.Empty(t, data)
}

func TestListEvents_PagingValidation(t *testing.T) {
	tests := []struct {
		name  string
		query string
	}{
		{"limit_above_max", "?limit=101"},
		{"limit_zero", "?limit=0"},
		{"limit_not_a_number", "?limit=abc"},
		{"negative_cursor", "?cursor=-5"},
		{"cursor_not_a_number", "?cursor=xyz"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := &fakeService{
				listEventsFn: func(context.Context, string, int32, int64) ([]domain.EventRecord, int64, error) {
					t.Fatal("service must not be called for invalid paging params")
					return nil, 0, nil
				},
			}

			rec := doRequest(t, svc, http.MethodGet, "/api/v1/shipments/CF12345ABCDE/events"+tt.query, "")

			require.Equal(t, http.StatusBadRequest, rec.Code)
			assert.Equal(t, "validation_failed", decodeError(t, rec)["code"])
		})
	}
}
