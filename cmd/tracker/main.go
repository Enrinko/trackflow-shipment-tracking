// Command tracker runs the shipment tracking service: REST API, event
// consumer and the admin endpoints. Migrations are applied on startup so a
// fresh `docker compose up` needs no manual steps.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"trackflow/internal/adminserver"
	"trackflow/internal/config"
	"trackflow/internal/logging"
	"trackflow/internal/tracker/api"
	"trackflow/internal/tracker/app"
	"trackflow/internal/tracker/storage"
)

const shutdownTimeout = 10 * time.Second

func main() {
	healthcheck := flag.Bool("healthcheck", false, "probe the local admin server and exit (used by container HEALTHCHECK)")
	flag.Parse()

	if *healthcheck {
		addr := os.Getenv("ADMIN_ADDR")
		if addr == "" {
			addr = ":9091"
		}
		if err := adminserver.Healthcheck(addr); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	cfg, err := config.LoadTracker()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	log := logging.New(cfg.LogLevel, "tracker")

	if err := run(cfg, log); err != nil {
		log.Error("tracker terminated", slog.Any("error", err))
		os.Exit(1)
	}
	log.Info("tracker stopped cleanly")
}

func run(cfg config.Tracker, log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Info("applying migrations")
	if err := storage.Migrate(cfg.DatabaseURL); err != nil {
		return err
	}

	pool, err := storage.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	svc := app.NewService(storage.NewRepo(pool))

	apiServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           api.NewRouter(svc, log),
		ReadHeaderTimeout: 5 * time.Second,
	}
	adminServer := adminserver.New(cfg.AdminAddr, map[string]adminserver.Checker{
		"postgres": pool.Ping,
	})

	g, ctx := errgroup.WithContext(ctx)
	g.Go(serveHTTP(ctx, apiServer, log, "api"))
	g.Go(serveHTTP(ctx, adminServer, log, "admin"))

	log.Info("tracker started", slog.String("http", cfg.HTTPAddr), slog.String("admin", cfg.AdminAddr))
	return g.Wait()
}

// serveHTTP runs one HTTP server and shuts it down gracefully when the group
// context is cancelled (signal received or a sibling failed).
func serveHTTP(ctx context.Context, srv *http.Server, log *slog.Logger, name string) func() error {
	return func() error {
		errCh := make(chan error, 1)
		go func() {
			if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
				errCh <- fmt.Errorf("%s server: %w", name, err)
				return
			}
			errCh <- nil
		}()

		select {
		case err := <-errCh:
			return err
		case <-ctx.Done():
			log.Info("shutting down", slog.String("server", name))
			shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
			defer cancel()
			if err := srv.Shutdown(shutdownCtx); err != nil {
				return fmt.Errorf("%s shutdown: %w", name, err)
			}
			return <-errCh
		}
	}
}
