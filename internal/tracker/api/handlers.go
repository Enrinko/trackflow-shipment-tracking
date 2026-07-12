package api

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"

	"trackflow/internal/domain"
)

const (
	maxBodyBytes    = 1 << 20 // 1 MiB is plenty for these payloads
	defaultPageSize = 20
	maxPageSize     = 100
)

type handlers struct {
	svc Service
	log *slog.Logger
}

type registerShipmentRequest struct {
	Origin      string `json:"origin"`
	Destination string `json:"destination"`
}

type shipmentResponse struct {
	ID             string     `json:"id"`
	TrackingNumber string     `json:"tracking_number"`
	Origin         string     `json:"origin"`
	Destination    string     `json:"destination"`
	Status         string     `json:"status"`
	LastEventAt    *time.Time `json:"last_event_at"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

func toShipmentResponse(s *domain.Shipment) shipmentResponse {
	return shipmentResponse{
		ID:             s.ID.String(),
		TrackingNumber: s.TrackingNumber,
		Origin:         s.Origin,
		Destination:    s.Destination,
		Status:         string(s.Status),
		LastEventAt:    s.LastEventAt,
		CreatedAt:      s.CreatedAt,
		UpdatedAt:      s.UpdatedAt,
	}
}

type eventResponse struct {
	EventID    string    `json:"event_id"`
	Type       string    `json:"type"`
	Location   string    `json:"location"`
	OccurredAt time.Time `json:"occurred_at"`
	Applied    bool      `json:"applied"`
	RecordedAt time.Time `json:"recorded_at"`
}

type eventsResponse struct {
	Data       []eventResponse `json:"data"`
	NextCursor *int64          `json:"next_cursor"`
}

func (h *handlers) registerShipment(w http.ResponseWriter, r *http.Request) {
	var req registerShipmentRequest
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		writeErrorEnvelope(w, http.StatusBadRequest, "bad_request",
			"request body must be valid JSON with fields: origin, destination", nil)
		return
	}

	shipment, err := h.svc.RegisterShipment(r.Context(), req.Origin, req.Destination)
	if err != nil {
		h.writeError(w, r, err)
		return
	}

	w.Header().Set("Location", "/api/v1/shipments/"+shipment.TrackingNumber)
	writeJSON(w, http.StatusCreated, toShipmentResponse(shipment))
}

func (h *handlers) getShipment(w http.ResponseWriter, r *http.Request) {
	shipment, err := h.svc.GetShipment(r.Context(), chi.URLParam(r, "trackingNumber"))
	if err != nil {
		h.writeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toShipmentResponse(shipment))
}

func (h *handlers) listEvents(w http.ResponseWriter, r *http.Request) {
	limit, beforeID, err := parsePaging(r)
	if err != nil {
		h.writeError(w, r, err)
		return
	}

	records, next, err := h.svc.ListEvents(r.Context(), chi.URLParam(r, "trackingNumber"), limit, beforeID)
	if err != nil {
		h.writeError(w, r, err)
		return
	}

	resp := eventsResponse{Data: make([]eventResponse, 0, len(records))}
	for _, rec := range records {
		resp.Data = append(resp.Data, eventResponse{
			EventID:    rec.EventID.String(),
			Type:       string(rec.Type),
			Location:   rec.Location,
			OccurredAt: rec.OccurredAt,
			Applied:    rec.Applied,
			RecordedAt: rec.RecordedAt,
		})
	}
	if next > 0 {
		resp.NextCursor = &next
	}
	writeJSON(w, http.StatusOK, resp)
}

func parsePaging(r *http.Request) (int32, int64, error) {
	limit := int64(defaultPageSize)
	if raw := r.URL.Query().Get("limit"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 32)
		if err != nil || parsed < 1 || parsed > maxPageSize {
			return 0, 0, domain.NewValidationError("limit",
				fmt.Sprintf("must be an integer between 1 and %d", maxPageSize))
		}
		limit = parsed
	}

	var beforeID int64
	if raw := r.URL.Query().Get("cursor"); raw != "" {
		parsed, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || parsed < 0 {
			return 0, 0, domain.NewValidationError("cursor", "must be a non-negative integer")
		}
		beforeID = parsed
	}

	return int32(limit), beforeID, nil
}
