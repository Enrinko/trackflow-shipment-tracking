package api

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"trackflow/internal/domain"
)

// errorEnvelope is the single error format of the whole API, documented in
// docs/openapi.yaml.
type errorEnvelope struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code    string       `json:"code"`
	Message string       `json:"message"`
	Fields  []fieldError `json:"fields,omitempty"`
}

type fieldError struct {
	Field   string `json:"field"`
	Message string `json:"message"`
}

// writeError is the one place translating domain errors into HTTP.
func (h *handlers) writeError(w http.ResponseWriter, r *http.Request, err error) {
	var verr *domain.ValidationError
	switch {
	case errors.As(err, &verr):
		fields := make([]fieldError, 0, len(verr.Fields))
		for _, f := range verr.Fields {
			fields = append(fields, fieldError{Field: f.Field, Message: f.Message})
		}
		writeErrorEnvelope(w, http.StatusBadRequest, "validation_failed", "request validation failed", fields)
	case errors.Is(err, domain.ErrShipmentNotFound):
		writeErrorEnvelope(w, http.StatusNotFound, "not_found", "shipment not found", nil)
	default:
		// Internal details go to the log, never to the client.
		h.log.LogAttrs(r.Context(), slog.LevelError, "internal error",
			slog.String("path", r.URL.Path), slog.Any("error", err))
		writeErrorEnvelope(w, http.StatusInternalServerError, "internal", "internal server error", nil)
	}
}

func writeErrorEnvelope(w http.ResponseWriter, status int, code, message string, fields []fieldError) {
	writeJSON(w, status, errorEnvelope{Error: errorBody{Code: code, Message: message, Fields: fields}})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	// Encoding to a ResponseWriter can only fail on a dead connection;
	// nothing sensible can be written at that point anyway.
	_ = json.NewEncoder(w).Encode(payload)
}
