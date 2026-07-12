// Package domain holds the shipment tracking core: statuses, events and the
// rules that connect them. It depends on nothing but the standard library and
// uuid, which keeps it trivially unit-testable.
package domain

import (
	"errors"
	"fmt"
	"strings"
)

// Sentinel errors returned by repositories and use cases. The HTTP layer maps
// them to status codes in exactly one place (internal/tracker/api).
var (
	// ErrShipmentNotFound is returned when a tracking number is unknown.
	ErrShipmentNotFound = errors.New("shipment not found")
	// ErrDuplicateTrackingNumber signals a (rare) generated-number collision;
	// the registration use case retries with a fresh number.
	ErrDuplicateTrackingNumber = errors.New("tracking number already exists")
)

// NewValidationError builds a single-field validation error; used by layers
// that validate one value at the edge (e.g. a path parameter).
func NewValidationError(field, message string) *ValidationError {
	return &ValidationError{Fields: []FieldError{{Field: field, Message: message}}}
}

// FieldError describes a single invalid field.
type FieldError struct {
	Field   string
	Message string
}

func (e FieldError) Error() string {
	return fmt.Sprintf("%s: %s", e.Field, e.Message)
}

// ValidationError aggregates all invalid fields of a request or event so the
// caller sees every problem at once instead of fixing them one by one.
type ValidationError struct {
	Fields []FieldError
}

func (e *ValidationError) Error() string {
	parts := make([]string, len(e.Fields))
	for i, f := range e.Fields {
		parts[i] = f.Error()
	}
	return "validation failed: " + strings.Join(parts, "; ")
}

// add appends a field error; used by builders below.
func (e *ValidationError) add(field, message string) {
	e.Fields = append(e.Fields, FieldError{Field: field, Message: message})
}

// errOrNil returns the error only when at least one field failed.
func (e *ValidationError) errOrNil() error {
	if len(e.Fields) == 0 {
		return nil
	}
	return e
}
