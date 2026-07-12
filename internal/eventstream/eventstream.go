// Package eventstream is the shared contract between ingest (producer) and
// tracker (consumer): stream provisioning, subject layout and the wire codec.
// Both sides ensure the stream idempotently, so start order does not matter.
package eventstream

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	trackingv1 "trackflow/gen/cargoflow/tracking/v1"
	"trackflow/internal/domain"
)

// DuplicateWindow is the broker-side dedup horizon for Nats-Msg-Id. Later
// duplicates are caught by the database UNIQUE constraint — two independent
// layers of idempotency.
const DuplicateWindow = 2 * time.Minute

// EnsureStream creates or updates the tracking stream. Idempotent.
func EnsureStream(ctx context.Context, js jetstream.JetStream, name, subjectPrefix string) (jetstream.Stream, error) {
	stream, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:        name,
		Description: "Shipment tracking events",
		Subjects:    []string{subjectPrefix + ".>"},
		Storage:     jetstream.FileStorage,
		Retention:   jetstream.LimitsPolicy,
		MaxAge:      7 * 24 * time.Hour,
		Duplicates:  DuplicateWindow,
	})
	if err != nil {
		return nil, fmt.Errorf("ensuring stream %s: %w", name, err)
	}
	return stream, nil
}

// EnsureConsumer creates or updates the tracker's durable pull consumer.
func EnsureConsumer(ctx context.Context, js jetstream.JetStream, streamName, durable string) (jetstream.Consumer, error) {
	consumer, err := js.CreateOrUpdateConsumer(ctx, streamName, jetstream.ConsumerConfig{
		Durable:       durable,
		Description:   "Tracker: materializes shipment status from events",
		AckPolicy:     jetstream.AckExplicitPolicy,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		AckWait:       30 * time.Second,
		// After MaxDeliver failed attempts the message parks in the stream;
		// an alerting rule on redelivery metrics is the operational answer.
		MaxDeliver: 5,
	})
	if err != nil {
		return nil, fmt.Errorf("ensuring consumer %s: %w", durable, err)
	}
	return consumer, nil
}

// Subject routes an event by tracking number: tracking.events.CFXXXXXXXXXX.
// One subject per shipment keeps per-shipment ordering inside the stream and
// leaves room for subject-filtered consumers later.
func Subject(prefix, trackingNumber string) string {
	return prefix + "." + trackingNumber
}

// Encode serializes a domain event into the wire format (proto).
func Encode(e domain.TrackingEvent) ([]byte, error) {
	msg := &trackingv1.TrackingEvent{
		EventId:        e.EventID.String(),
		TrackingNumber: e.TrackingNumber,
		Type:           typeToProto(e.Type),
		Location:       e.Location,
		OccurredAt:     timestamppb.New(e.OccurredAt),
	}
	data, err := proto.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encoding event %s: %w", e.EventID, err)
	}
	return data, nil
}

// Decode parses a wire payload back into a validated domain event shape.
// It does NOT re-run business validation: the producer already did, and the
// consumer's job is to apply facts, not to argue with them.
func Decode(data []byte) (domain.TrackingEvent, error) {
	var msg trackingv1.TrackingEvent
	if err := proto.Unmarshal(data, &msg); err != nil {
		return domain.TrackingEvent{}, fmt.Errorf("decoding event payload: %w", err)
	}
	return FromProto(&msg)
}

// FromProto converts the wire message into the domain type.
func FromProto(msg *trackingv1.TrackingEvent) (domain.TrackingEvent, error) {
	eventID, err := uuid.Parse(msg.GetEventId())
	if err != nil {
		return domain.TrackingEvent{}, fmt.Errorf("event_id: %w", err)
	}
	typ, err := TypeFromProto(msg.GetType())
	if err != nil {
		return domain.TrackingEvent{}, err
	}
	return domain.TrackingEvent{
		EventID:        eventID,
		TrackingNumber: msg.GetTrackingNumber(),
		Type:           typ,
		Location:       msg.GetLocation(),
		OccurredAt:     msg.GetOccurredAt().AsTime(),
	}, nil
}

var typeToProtoMap = map[domain.EventType]trackingv1.EventType{
	domain.EventPickedUp:       trackingv1.EventType_EVENT_TYPE_PICKED_UP,
	domain.EventDeparted:       trackingv1.EventType_EVENT_TYPE_DEPARTED,
	domain.EventArrivedAtHub:   trackingv1.EventType_EVENT_TYPE_ARRIVED_AT_HUB,
	domain.EventOutForDelivery: trackingv1.EventType_EVENT_TYPE_OUT_FOR_DELIVERY,
	domain.EventDelivered:      trackingv1.EventType_EVENT_TYPE_DELIVERED,
	domain.EventCancelled:      trackingv1.EventType_EVENT_TYPE_CANCELLED,
}

func typeToProto(t domain.EventType) trackingv1.EventType {
	return typeToProtoMap[t]
}

// TypeFromProto maps the wire enum to the domain vocabulary.
func TypeFromProto(t trackingv1.EventType) (domain.EventType, error) {
	for dt, pt := range typeToProtoMap {
		if pt == t {
			return dt, nil
		}
	}
	return "", fmt.Errorf("unknown event type %s", t)
}
