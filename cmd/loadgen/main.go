// Command loadgen demonstrates pipeline throughput: it registers shipments
// through the REST API, then floods the gRPC ingest with realistic event
// sequences and reports the sustained rate.
//
// Run inside the compose network:
//
//	make loadgen                    # 5000 events over 200 shipments
//	EVENTS=20000 SHIPMENTS=1000 make loadgen
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	trackingv1 "trackflow/gen/cargoflow/tracking/v1"
)

func main() {
	var (
		target      = flag.String("target", "ingest:9090", "ingest gRPC address")
		apiBase     = flag.String("api", "http://tracker:8080", "tracker REST base URL")
		shipments   = flag.Int("shipments", 200, "shipments to register")
		events      = flag.Int("events", 5000, "total events to publish")
		concurrency = flag.Int("concurrency", 8, "parallel publisher workers")
		batchSize   = flag.Int("batch", 100, "events per PublishEvents call")
	)
	flag.Parse()

	if err := run(*target, *apiBase, *shipments, *events, *concurrency, *batchSize); err != nil {
		fmt.Fprintln(os.Stderr, "loadgen:", err)
		os.Exit(1)
	}
}

// journey is the ordered list of event types a shipment goes through.
var journey = []trackingv1.EventType{
	trackingv1.EventType_EVENT_TYPE_PICKED_UP,
	trackingv1.EventType_EVENT_TYPE_DEPARTED,
	trackingv1.EventType_EVENT_TYPE_ARRIVED_AT_HUB,
	trackingv1.EventType_EVENT_TYPE_DEPARTED,
	trackingv1.EventType_EVENT_TYPE_ARRIVED_AT_HUB,
	trackingv1.EventType_EVENT_TYPE_OUT_FOR_DELIVERY,
	trackingv1.EventType_EVENT_TYPE_DELIVERED,
}

func run(target, apiBase string, shipments, totalEvents, concurrency, batchSize int) error {
	// Each shipment yields len(journey) meaningful events; anything beyond
	// would hit a terminal status and pollute the demo with rejects.
	if needed := (totalEvents + len(journey) - 1) / len(journey); shipments < needed {
		fmt.Printf("raising shipments %d -> %d so every event stays a valid transition\n", shipments, needed)
		shipments = needed
	}
	fmt.Printf("registering %d shipments via %s ...\n", shipments, apiBase)
	trackingNumbers, err := registerShipments(apiBase, shipments)
	if err != nil {
		return err
	}

	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("dialing ingest: %w", err)
	}
	defer func() { _ = conn.Close() }()
	client := trackingv1.NewTrackingIngestServiceClient(conn)

	// Pre-generate the workload so the measurement covers publishing only.
	batches := buildBatches(trackingNumbers, totalEvents, batchSize)

	fmt.Printf("publishing %d events in %d batches (%d workers, batch=%d) ...\n",
		totalEvents, len(batches), concurrency, batchSize)

	var accepted, rejected atomic.Int64
	work := make(chan *trackingv1.PublishEventsRequest)
	var wg sync.WaitGroup

	start := time.Now()
	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for req := range work {
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				resp, err := client.PublishEvents(ctx, req)
				cancel()
				if err != nil {
					fmt.Fprintln(os.Stderr, "publish failed:", err)
					continue
				}
				for _, r := range resp.GetResults() {
					if r.GetAck() == trackingv1.EventResult_ACK_ACCEPTED {
						accepted.Add(1)
					} else {
						rejected.Add(1)
					}
				}
			}
		}()
	}
	for _, b := range batches {
		work <- b
	}
	close(work)
	wg.Wait()
	elapsed := time.Since(start)

	rate := float64(accepted.Load()) / elapsed.Seconds()
	fmt.Printf("done: %d accepted, %d rejected in %s (%.0f events/s ingest-side)\n",
		accepted.Load(), rejected.Load(), elapsed.Round(time.Millisecond), rate)

	return waitMaterialized(apiBase, trackingNumbers[0])
}

func registerShipments(apiBase string, n int) ([]string, error) {
	client := &http.Client{Timeout: 10 * time.Second}
	numbers := make([]string, 0, n)
	for i := 0; i < n; i++ {
		body := bytes.NewBufferString(`{"origin":"Moscow","destination":"Kazan"}`)
		req, err := http.NewRequestWithContext(context.Background(),
			http.MethodPost, apiBase+"/api/v1/shipments", body)
		if err != nil {
			return nil, fmt.Errorf("building register request: %w", err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("registering shipment: %w", err)
		}
		var dto struct {
			TrackingNumber string `json:"tracking_number"`
		}
		err = json.NewDecoder(resp.Body).Decode(&dto)
		_ = resp.Body.Close()
		if err != nil || dto.TrackingNumber == "" {
			return nil, fmt.Errorf("unexpected register response (status %d): %w", resp.StatusCode, err)
		}
		numbers = append(numbers, dto.TrackingNumber)
	}
	return numbers, nil
}

func buildBatches(trackingNumbers []string, totalEvents, batchSize int) []*trackingv1.PublishEventsRequest {
	base := time.Now().UTC().Add(-24 * time.Hour)
	progress := make([]int, len(trackingNumbers)) // journey step per shipment

	// unfinished tracks shipments that still have journey steps left, so the
	// generated load is 100% valid transitions (interleaved across shipments).
	unfinished := make([]int, len(trackingNumbers))
	for i := range unfinished {
		unfinished[i] = i
	}

	var batches []*trackingv1.PublishEventsRequest
	current := &trackingv1.PublishEventsRequest{}
	for produced := 0; produced < totalEvents && len(unfinished) > 0; produced++ {
		pick := rand.Intn(len(unfinished))
		idx := unfinished[pick]
		step := progress[idx]
		progress[idx]++
		if progress[idx] == len(journey) {
			unfinished[pick] = unfinished[len(unfinished)-1]
			unfinished = unfinished[:len(unfinished)-1]
		}
		current.Events = append(current.Events, &trackingv1.TrackingEvent{
			EventId:        uuid.NewString(),
			TrackingNumber: trackingNumbers[idx],
			Type:           journey[step],
			Location:       fmt.Sprintf("loadgen hop %d", step),
			OccurredAt:     timestamppb.New(base.Add(time.Duration(progress[idx]) * time.Minute)),
		})
		if len(current.Events) == batchSize {
			batches = append(batches, current)
			current = &trackingv1.PublishEventsRequest{}
		}
	}
	if len(current.Events) > 0 {
		batches = append(batches, current)
	}
	return batches
}

// waitMaterialized polls one shipment until the consumer has visibly caught
// up, so the reported numbers mean "accepted AND being applied".
func waitMaterialized(apiBase, trackingNumber string) error {
	client := &http.Client{Timeout: 5 * time.Second}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		req, err := http.NewRequestWithContext(context.Background(),
			http.MethodGet, apiBase+"/api/v1/shipments/"+trackingNumber, nil)
		if err != nil {
			return fmt.Errorf("building status request: %w", err)
		}
		resp, err := client.Do(req)
		if err == nil {
			var dto struct {
				Status string `json:"status"`
			}
			decodeErr := json.NewDecoder(resp.Body).Decode(&dto)
			_ = resp.Body.Close()
			if decodeErr == nil && dto.Status != "REGISTERED" {
				fmt.Printf("sample shipment %s materialized with status %s\n", trackingNumber, dto.Status)
				return nil
			}
		}
		time.Sleep(300 * time.Millisecond)
	}
	return fmt.Errorf("shipment %s not materialized within 30s", trackingNumber)
}
