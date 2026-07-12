// Package api is the tracker's HTTP edge: routing, request parsing,
// validation of transport-level parameters and the single place where
// domain errors become HTTP status codes.
package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"trackflow/internal/domain"
)

// Service is what the HTTP layer needs from the application layer.
type Service interface {
	RegisterShipment(ctx context.Context, origin, destination string) (*domain.Shipment, error)
	GetShipment(ctx context.Context, trackingNumber string) (*domain.Shipment, error)
	ListEvents(ctx context.Context, trackingNumber string, limit int32, beforeID int64) ([]domain.EventRecord, int64, error)
}

// NewRouter wires the public REST API.
func NewRouter(svc Service, log *slog.Logger) http.Handler {
	h := &handlers{svc: svc, log: log}

	r := chi.NewRouter()
	r.Use(middleware.RequestID)
	r.Use(requestLogger(log))
	r.Use(middleware.Recoverer)
	r.Use(middleware.Timeout(15 * time.Second))

	r.Route("/api/v1", func(r chi.Router) {
		r.Post("/shipments", h.registerShipment)
		r.Get("/shipments/{trackingNumber}", h.getShipment)
		r.Get("/shipments/{trackingNumber}/events", h.listEvents)
	})

	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		writeErrorEnvelope(w, http.StatusNotFound, "not_found", "resource not found", nil)
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeErrorEnvelope(w, http.StatusMethodNotAllowed, "method_not_allowed", "method not allowed", nil)
	})

	return r
}

// requestLogger emits one structured line per request — enough to trace
// traffic without a full-blown middleware dependency.
func requestLogger(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			next.ServeHTTP(ww, r)
			log.LogAttrs(r.Context(), slog.LevelInfo, "http request",
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", ww.Status()),
				slog.Duration("duration", time.Since(start)),
				slog.String("request_id", middleware.GetReqID(r.Context())),
			)
		})
	}
}
