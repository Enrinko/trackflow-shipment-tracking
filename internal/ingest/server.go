// Package ingest implements the gRPC write-path: validate tracking events
// and publish them into JetStream. Stateless by design — no database, no
// cache — which makes it trivially horizontally scalable.
package ingest

import (
	"context"
	"log/slog"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	trackingv1 "trackflow/gen/cargoflow/tracking/v1"
	"trackflow/internal/domain"
	"trackflow/internal/eventstream"
)

// MaxBatchSize bounds one PublishEvents call. Producers batch for
// throughput; the cap keeps a single call from monopolizing the connection.
const MaxBatchSize = 500

// Publisher is the broker seam (JetStream in production, a fake in tests).
type Publisher interface {
	// Publish sends one event payload; msgID feeds broker-side deduplication.
	Publish(ctx context.Context, subject, msgID string, data []byte) error
}

var eventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "trackflow_ingest_events_total",
	Help: "Tracking events received by the ingest gRPC API, by result.",
}, []string{"result"})

// Server implements cargoflow.tracking.v1.TrackingIngestService.
type Server struct {
	trackingv1.UnimplementedTrackingIngestServiceServer

	pub           Publisher
	subjectPrefix string
	log           *slog.Logger
	now           func() time.Time
}

// Option configures the Server.
type Option func(*Server)

// WithClock injects a deterministic clock for tests.
func WithClock(now func() time.Time) Option {
	return func(s *Server) { s.now = now }
}

func NewServer(pub Publisher, subjectPrefix string, log *slog.Logger, opts ...Option) *Server {
	s := &Server{pub: pub, subjectPrefix: subjectPrefix, log: log, now: time.Now}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// PublishEvents validates each event and publishes the accepted ones.
// Per-event validation failures are business answers (ACK_REJECTED), not
// transport errors; a broker outage fails the whole call so the client
// retries the batch — dedup by event_id makes retries safe.
func (s *Server) PublishEvents(ctx context.Context, req *trackingv1.PublishEventsRequest) (*trackingv1.PublishEventsResponse, error) {
	events := req.GetEvents()
	if len(events) == 0 {
		return nil, status.Error(codes.InvalidArgument, "events must not be empty")
	}
	if len(events) > MaxBatchSize {
		return nil, status.Errorf(codes.InvalidArgument, "batch of %d exceeds the limit of %d", len(events), MaxBatchSize)
	}

	now := s.now().UTC()
	results := make([]*trackingv1.EventResult, 0, len(events))

	for _, pb := range events {
		result := &trackingv1.EventResult{EventId: pb.GetEventId()}

		event, err := s.toValidatedDomain(pb, now)
		if err != nil {
			result.Ack = trackingv1.EventResult_ACK_REJECTED
			result.Error = err.Error()
			eventsTotal.WithLabelValues("rejected").Inc()
			results = append(results, result)
			continue
		}

		payload, err := eventstream.Encode(event)
		if err != nil {
			// Marshalling a validated event cannot fail in practice; if it
			// does, it is our bug, not the client's.
			s.log.LogAttrs(ctx, slog.LevelError, "encoding event", slog.Any("error", err))
			return nil, status.Error(codes.Internal, "internal error")
		}

		subject := eventstream.Subject(s.subjectPrefix, event.TrackingNumber)
		if err := s.pub.Publish(ctx, subject, event.EventID.String(), payload); err != nil {
			s.log.LogAttrs(ctx, slog.LevelError, "publishing event",
				slog.String("subject", subject), slog.Any("error", err))
			eventsTotal.WithLabelValues("publish_error").Inc()
			return nil, status.Error(codes.Unavailable, "event stream is unavailable, retry the batch")
		}

		result.Ack = trackingv1.EventResult_ACK_ACCEPTED
		eventsTotal.WithLabelValues("accepted").Inc()
		results = append(results, result)
	}

	return &trackingv1.PublishEventsResponse{Results: results}, nil
}

func (s *Server) toValidatedDomain(pb *trackingv1.TrackingEvent, now time.Time) (domain.TrackingEvent, error) {
	event, err := eventstream.FromProto(pb)
	if err != nil {
		return domain.TrackingEvent{}, err
	}
	if err := event.Validate(now); err != nil {
		return domain.TrackingEvent{}, err
	}
	return event, nil
}
