// Package config loads and validates service configuration from the
// environment at startup — fail fast, not on first use.
package config

import (
	"fmt"

	"github.com/caarlos0/env/v11"
)

// Tracker configures the tracker service (REST API + event consumer).
type Tracker struct {
	HTTPAddr    string `env:"HTTP_ADDR" envDefault:":8080"`
	AdminAddr   string `env:"ADMIN_ADDR" envDefault:":9091"`
	DatabaseURL string `env:"DATABASE_URL,required,notEmpty"`
	RedisAddr   string `env:"REDIS_ADDR,required,notEmpty"`
	NATSURL     string `env:"NATS_URL,required,notEmpty"`
	LogLevel    string `env:"LOG_LEVEL" envDefault:"info"`

	// Consumer tuning: how many events one fetch may take and how long to
	// wait for a batch to fill before processing what is there.
	ConsumerBatchSize   int    `env:"CONSUMER_BATCH_SIZE" envDefault:"128"`
	ConsumerBatchWaitMS int    `env:"CONSUMER_BATCH_WAIT_MS" envDefault:"300"`
	CacheTTLSeconds     int    `env:"CACHE_TTL_SECONDS" envDefault:"300"`
	StreamName          string `env:"NATS_STREAM" envDefault:"TRACKING"`
	SubjectPrefix       string `env:"NATS_SUBJECT_PREFIX" envDefault:"tracking.events"`
	ConsumerName        string `env:"NATS_CONSUMER" envDefault:"tracker"`
}

// Ingest configures the gRPC ingest service.
type Ingest struct {
	GRPCAddr      string `env:"GRPC_ADDR" envDefault:":9090"`
	AdminAddr     string `env:"ADMIN_ADDR" envDefault:":9091"`
	NATSURL       string `env:"NATS_URL,required,notEmpty"`
	LogLevel      string `env:"LOG_LEVEL" envDefault:"info"`
	StreamName    string `env:"NATS_STREAM" envDefault:"TRACKING"`
	SubjectPrefix string `env:"NATS_SUBJECT_PREFIX" envDefault:"tracking.events"`
}

func LoadTracker() (Tracker, error) {
	var cfg Tracker
	if err := env.Parse(&cfg); err != nil {
		return Tracker{}, fmt.Errorf("loading tracker config: %w", err)
	}
	return cfg, nil
}

func LoadIngest() (Ingest, error) {
	var cfg Ingest
	if err := env.Parse(&cfg); err != nil {
		return Ingest{}, fmt.Errorf("loading ingest config: %w", err)
	}
	return cfg, nil
}
