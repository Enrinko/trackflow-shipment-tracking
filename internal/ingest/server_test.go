package ingest_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	trackingv1 "trackflow/gen/cargoflow/tracking/v1"
	"trackflow/internal/ingest"
)

type publishedMsg struct {
	subject string
	msgID   string
	data    []byte
}

type fakePublisher struct {
	published []publishedMsg
	err       error
}

func (f *fakePublisher) Publish(_ context.Context, subject, msgID string, data []byte) error {
	if f.err != nil {
		return f.err
	}
	f.published = append(f.published, publishedMsg{subject: subject, msgID: msgID, data: data})
	return nil
}

func fixedNow() time.Time {
	return time.Date(2026, 7, 12, 12, 0, 0, 0, time.UTC)
}

func newServer(pub ingest.Publisher) *ingest.Server {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	return ingest.NewServer(pub, "tracking.events", log, ingest.WithClock(fixedNow))
}

func validProtoEvent() *trackingv1.TrackingEvent {
	return &trackingv1.TrackingEvent{
		EventId:        uuid.NewString(),
		TrackingNumber: "CF12345ABCDE",
		Type:           trackingv1.EventType_EVENT_TYPE_DEPARTED,
		Location:       "Moscow hub",
		OccurredAt:     timestamppb.New(fixedNow().Add(-time.Hour)),
	}
}

func TestPublishEvents_AllAccepted(t *testing.T) {
	pub := &fakePublisher{}
	srv := newServer(pub)

	e1, e2 := validProtoEvent(), validProtoEvent()
	resp, err := srv.PublishEvents(context.Background(), &trackingv1.PublishEventsRequest{
		Events: []*trackingv1.TrackingEvent{e1, e2},
	})

	require.NoError(t, err)
	require.Len(t, resp.GetResults(), 2)
	for i, res := range resp.GetResults() {
		assert.Equal(t, trackingv1.EventResult_ACK_ACCEPTED, res.GetAck(), "result %d", i)
		assert.Empty(t, res.GetError())
	}
	require.Len(t, pub.published, 2)
	assert.Equal(t, "tracking.events.CF12345ABCDE", pub.published[0].subject)
	assert.Equal(t, e1.GetEventId(), pub.published[0].msgID)
	assert.NotEmpty(t, pub.published[0].data)
}

func TestPublishEvents_InvalidEventRejectedOthersAccepted(t *testing.T) {
	pub := &fakePublisher{}
	srv := newServer(pub)

	bad := validProtoEvent()
	bad.TrackingNumber = "garbage"
	good := validProtoEvent()

	resp, err := srv.PublishEvents(context.Background(), &trackingv1.PublishEventsRequest{
		Events: []*trackingv1.TrackingEvent{bad, good},
	})

	require.NoError(t, err)
	require.Len(t, resp.GetResults(), 2)
	assert.Equal(t, trackingv1.EventResult_ACK_REJECTED, resp.GetResults()[0].GetAck())
	assert.Contains(t, resp.GetResults()[0].GetError(), "tracking_number")
	assert.Equal(t, trackingv1.EventResult_ACK_ACCEPTED, resp.GetResults()[1].GetAck())
	require.Len(t, pub.published, 1, "rejected event must not reach the broker")
}

func TestPublishEvents_FutureTimestampRejected(t *testing.T) {
	pub := &fakePublisher{}
	srv := newServer(pub)

	e := validProtoEvent()
	e.OccurredAt = timestamppb.New(fixedNow().Add(time.Hour))

	resp, err := srv.PublishEvents(context.Background(), &trackingv1.PublishEventsRequest{
		Events: []*trackingv1.TrackingEvent{e},
	})

	require.NoError(t, err)
	assert.Equal(t, trackingv1.EventResult_ACK_REJECTED, resp.GetResults()[0].GetAck())
	assert.Empty(t, pub.published)
}

func TestPublishEvents_EmptyBatchIsInvalidArgument(t *testing.T) {
	srv := newServer(&fakePublisher{})

	_, err := srv.PublishEvents(context.Background(), &trackingv1.PublishEventsRequest{})

	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestPublishEvents_OversizedBatchIsInvalidArgument(t *testing.T) {
	srv := newServer(&fakePublisher{})

	events := make([]*trackingv1.TrackingEvent, ingest.MaxBatchSize+1)
	for i := range events {
		events[i] = validProtoEvent()
	}

	_, err := srv.PublishEvents(context.Background(), &trackingv1.PublishEventsRequest{Events: events})

	require.Error(t, err)
	assert.Equal(t, codes.InvalidArgument, status.Code(err))
}

func TestPublishEvents_BrokerDownFailsWholeCall(t *testing.T) {
	pub := &fakePublisher{err: errors.New("nats: connection closed")}
	srv := newServer(pub)

	_, err := srv.PublishEvents(context.Background(), &trackingv1.PublishEventsRequest{
		Events: []*trackingv1.TrackingEvent{validProtoEvent()},
	})

	require.Error(t, err)
	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.NotContains(t, err.Error(), "connection closed",
		"broker internals must not leak to clients")
}
