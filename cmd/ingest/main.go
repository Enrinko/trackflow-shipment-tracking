// Command ingest runs the gRPC write-path service: validate tracking events
// and publish them into NATS JetStream.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	trackingv1 "trackflow/gen/cargoflow/tracking/v1"
	"trackflow/internal/adminserver"
	"trackflow/internal/config"
	"trackflow/internal/eventstream"
	"trackflow/internal/ingest"
	"trackflow/internal/logging"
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

	cfg, err := config.LoadIngest()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	log := logging.New(cfg.LogLevel, "ingest")

	if err := run(cfg, log); err != nil {
		log.Error("ingest terminated", slog.Any("error", err))
		os.Exit(1)
	}
	log.Info("ingest stopped cleanly")
}

func run(cfg config.Ingest, log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	nc, err := nats.Connect(cfg.NATSURL,
		nats.Name("trackflow-ingest"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
	)
	if err != nil {
		return fmt.Errorf("connecting to nats: %w", err)
	}
	defer nc.Drain() //nolint:errcheck // best-effort drain on shutdown

	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("creating jetstream context: %w", err)
	}
	if _, err := eventstream.EnsureStream(ctx, js, cfg.StreamName, cfg.SubjectPrefix); err != nil {
		return err
	}

	grpcServer := grpc.NewServer()
	trackingv1.RegisterTrackingIngestServiceServer(grpcServer,
		ingest.NewServer(ingest.NewJetStreamPublisher(js), cfg.SubjectPrefix, log))
	// Reflection makes manual poking with grpcurl trivial; harmless for an
	// internal service.
	reflection.Register(grpcServer)

	adminServer := adminserver.New(cfg.AdminAddr, map[string]adminserver.Checker{
		"nats": func(context.Context) error {
			if !nc.IsConnected() {
				return fmt.Errorf("nats connection is %s", nc.Status())
			}
			return nil
		},
	})

	g, ctx := errgroup.WithContext(ctx)

	g.Go(func() error {
		var lc net.ListenConfig
		lis, err := lc.Listen(ctx, "tcp", cfg.GRPCAddr)
		if err != nil {
			return fmt.Errorf("listening on %s: %w", cfg.GRPCAddr, err)
		}
		if err := grpcServer.Serve(lis); err != nil {
			return fmt.Errorf("grpc server: %w", err)
		}
		return nil
	})
	g.Go(func() error {
		<-ctx.Done()
		log.Info("shutting down grpc server")
		done := make(chan struct{})
		go func() {
			grpcServer.GracefulStop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(shutdownTimeout):
			log.Warn("graceful stop timed out, forcing")
			grpcServer.Stop()
		}
		return nil
	})
	g.Go(func() error {
		if err := adminServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("admin server: %w", err)
		}
		return nil
	})
	g.Go(func() error {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		return adminServer.Shutdown(shutdownCtx)
	})

	log.Info("ingest started", slog.String("grpc", cfg.GRPCAddr), slog.String("admin", cfg.AdminAddr))
	return g.Wait()
}
