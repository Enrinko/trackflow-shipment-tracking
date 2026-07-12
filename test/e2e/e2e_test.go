//go:build e2e

// Package e2e drives the full stack over its public interfaces only:
// REST to register and read, gRPC to ingest. Nothing here touches the
// database or the broker directly — if these tests pass, the pipeline
// REST -> gRPC -> JetStream -> consumer -> PostgreSQL/Redis works.
package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	trackingv1 "trackflow/gen/cargoflow/tracking/v1"
)

var (
	baseURL    string
	grpcClient trackingv1.TrackingIngestServiceClient
)

func TestMain(m *testing.M) {
	baseURL = os.Getenv("TRACKER_BASE_URL")
	target := os.Getenv("INGEST_GRPC_TARGET")
	if baseURL == "" || target == "" {
		panic("TRACKER_BASE_URL and INGEST_GRPC_TARGET are required (run via docker compose tools)")
	}

	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		panic(err)
	}
	grpcClient = trackingv1.NewTrackingIngestServiceClient(conn)

	code := m.Run()
	_ = conn.Close()
	os.Exit(code)
}

type shipmentDTO struct {
	TrackingNumber string  `json:"tracking_number"`
	Status         string  `json:"status"`
	LastEventAt    *string `json:"last_event_at"`
}

type eventsDTO struct {
	Data []struct {
		Type    string `json:"type"`
		Applied bool   `json:"applied"`
	} `json:"data"`
	NextCursor *int64 `json:"next_cursor"`
}

func registerShipment(t *testing.T) string {
	t.Helper()
	body := bytes.NewBufferString(`{"origin":"Moscow","destination":"Kazan"}`)
	resp, err := http.Post(baseURL+"/api/v1/shipments", "application/json", body)
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusCreated, resp.StatusCode)

	var s shipmentDTO
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&s))
	require.NotEmpty(t, s.TrackingNumber)
	require.Equal(t, "REGISTERED", s.Status)
	return s.TrackingNumber
}

func getShipment(t *testing.T, tn string) (shipmentDTO, int) {
	t.Helper()
	resp, err := http.Get(baseURL + "/api/v1/shipments/" + tn)
	require.NoError(t, err)
	defer resp.Body.Close()
	var s shipmentDTO
	if resp.StatusCode == http.StatusOK {
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&s))
	}
	return s, resp.StatusCode
}

func waitForStatus(t *testing.T, tn, want string) shipmentDTO {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var last shipmentDTO
	for time.Now().Before(deadline) {
		s, code := getShipment(t, tn)
		require.Equal(t, http.StatusOK, code)
		last = s
		if s.Status == want {
			return s
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("shipment %s never reached %s (last status %s)", tn, want, last.Status)
	return last
}

func publish(t *testing.T, events ...*trackingv1.TrackingEvent) *trackingv1.PublishEventsResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := grpcClient.PublishEvents(ctx, &trackingv1.PublishEventsRequest{Events: events})
	require.NoError(t, err)
	return resp
}

func event(tn string, typ trackingv1.EventType, occurredAt time.Time) *trackingv1.TrackingEvent {
	return &trackingv1.TrackingEvent{
		EventId:        uuid.NewString(),
		TrackingNumber: tn,
		Type:           typ,
		Location:       "e2e",
		OccurredAt:     timestamppb.New(occurredAt),
	}
}

func TestShipmentLifecycleEndToEnd(t *testing.T) {
	tn := registerShipment(t)
	base := time.Now().UTC().Add(-time.Hour)

	// Leg 1: pickup + departure, plus an exact duplicate of the pickup scan
	// (device retry) — the duplicate must be absorbed somewhere in the
	// pipeline (broker window or DB constraint).
	pickup := event(tn, trackingv1.EventType_EVENT_TYPE_PICKED_UP, base)
	resp := publish(t, pickup, event(tn, trackingv1.EventType_EVENT_TYPE_DEPARTED, base.Add(5*time.Minute)), pickup)
	for _, r := range resp.GetResults() {
		assert.Equal(t, trackingv1.EventResult_ACK_ACCEPTED, r.GetAck())
	}
	waitForStatus(t, tn, "IN_TRANSIT")

	// Leg 2: the shipment reaches the hub; then a LATE departed scan from
	// the past arrives — it must not regress the status.
	publish(t, event(tn, trackingv1.EventType_EVENT_TYPE_ARRIVED_AT_HUB, base.Add(20*time.Minute)))
	waitForStatus(t, tn, "AT_HUB")
	publish(t, event(tn, trackingv1.EventType_EVENT_TYPE_DEPARTED, base.Add(10*time.Minute)))

	// Leg 3: delivery.
	publish(t,
		event(tn, trackingv1.EventType_EVENT_TYPE_OUT_FOR_DELIVERY, base.Add(30*time.Minute)),
		event(tn, trackingv1.EventType_EVENT_TYPE_DELIVERED, base.Add(40*time.Minute)),
	)
	final := waitForStatus(t, tn, "DELIVERED")
	require.NotNil(t, final.LastEventAt)

	// An event after the terminal status is recorded but changes nothing.
	publish(t, event(tn, trackingv1.EventType_EVENT_TYPE_PICKED_UP, base.Add(50*time.Minute)))

	// Give the consumer a moment to persist the tail events, then audit.
	require.Eventually(t, func() bool {
		history := getEvents(t, tn)
		return len(history.Data) == 7
	}, 10*time.Second, 200*time.Millisecond, "expected exactly 7 history entries (6 unique + 1 late), duplicate absorbed")

	history := getEvents(t, tn)
	applied := 0
	for _, e := range history.Data {
		if e.Applied {
			applied++
		}
	}
	assert.Equal(t, 5, applied, "5 applied: pickup, depart, hub, out-for-delivery, delivered")

	s, code := getShipment(t, tn)
	require.Equal(t, http.StatusOK, code)
	assert.Equal(t, "DELIVERED", s.Status, "late and post-terminal events must not move the status")
}

func getEvents(t *testing.T, tn string) eventsDTO {
	t.Helper()
	resp, err := http.Get(baseURL + "/api/v1/shipments/" + tn + "/events?limit=50")
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var ev eventsDTO
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&ev))
	return ev
}

func TestEventsPaginationEndToEnd(t *testing.T) {
	tn := registerShipment(t)
	base := time.Now().UTC().Add(-time.Hour)

	publish(t,
		event(tn, trackingv1.EventType_EVENT_TYPE_PICKED_UP, base),
		event(tn, trackingv1.EventType_EVENT_TYPE_DEPARTED, base.Add(time.Minute)),
		event(tn, trackingv1.EventType_EVENT_TYPE_ARRIVED_AT_HUB, base.Add(2*time.Minute)),
	)
	waitForStatus(t, tn, "AT_HUB")

	resp, err := http.Get(baseURL + "/api/v1/shipments/" + tn + "/events?limit=2")
	require.NoError(t, err)
	defer resp.Body.Close()
	var page1 eventsDTO
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&page1))
	require.Len(t, page1.Data, 2)
	require.NotNil(t, page1.NextCursor)

	resp2, err := http.Get(fmt.Sprintf("%s/api/v1/shipments/%s/events?limit=2&cursor=%d", baseURL, tn, *page1.NextCursor))
	require.NoError(t, err)
	defer resp2.Body.Close()
	var page2 eventsDTO
	require.NoError(t, json.NewDecoder(resp2.Body).Decode(&page2))
	require.Len(t, page2.Data, 1)
	assert.Nil(t, page2.NextCursor)
}

func TestUnknownShipmentReturns404(t *testing.T) {
	_, code := getShipment(t, "CFZZZZZZZZZ9")
	assert.Equal(t, http.StatusNotFound, code)
}

func TestRejectedEventDoesNotEnterThePipeline(t *testing.T) {
	resp := publish(t, &trackingv1.TrackingEvent{
		EventId:        uuid.NewString(),
		TrackingNumber: "not-a-tracking-number",
		Type:           trackingv1.EventType_EVENT_TYPE_PICKED_UP,
		OccurredAt:     timestamppb.New(time.Now().UTC()),
	})
	require.Len(t, resp.GetResults(), 1)
	assert.Equal(t, trackingv1.EventResult_ACK_REJECTED, resp.GetResults()[0].GetAck())
	assert.Contains(t, resp.GetResults()[0].GetError(), "tracking_number")
}
