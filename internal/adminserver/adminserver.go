// Package adminserver serves the operational endpoints (/healthz, /readyz,
// /metrics) on a separate, unpublished port, and provides the client used by
// the container HEALTHCHECK (distroless images have no curl or wget).
package adminserver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Checker reports whether one dependency is usable right now.
type Checker func(ctx context.Context) error

// New builds the admin HTTP server.
//   - /healthz — liveness: the process is up and serving.
//   - /readyz  — readiness: every dependency answers within the budget.
//   - /metrics — Prometheus registry.
func New(addr string, readiness map[string]Checker) *http.Server {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		status := http.StatusOK
		details := make(map[string]string, len(readiness))
		for name, check := range readiness {
			if err := check(ctx); err != nil {
				status = http.StatusServiceUnavailable
				details[name] = err.Error()
			} else {
				details[name] = "ok"
			}
		}
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(details)
	})

	mux.Handle("GET /metrics", promhttp.Handler())

	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
}

// Healthcheck performs the container liveness probe against the local admin
// server; wired to the `-healthcheck` flag of each service binary.
func Healthcheck(addr string) error {
	client := &http.Client{Timeout: 2 * time.Second}
	url := fmt.Sprintf("http://127.0.0.1%s/healthz", addr)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("healthcheck: unexpected status %d", resp.StatusCode)
	}
	return nil
}
