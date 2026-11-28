package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr                  string
	DatabaseURL               string
	Workers                   int
	Lease                     time.Duration
	PollInterval              time.Duration
	MaxBodyBytes              int64
	MaxDeliveryTimeout        time.Duration
	BulkheadPerEndpoint       int
	BreakerConsecutiveFailure int
	BreakerFailureRatio       float64
	BreakerMinRequests        int
	BreakerWindow             int
	BreakerCooldown           time.Duration
	BackoffBase               time.Duration
	BackoffMax                time.Duration
	ShutdownTimeout           time.Duration
	AutoMigrate               bool
	LogLevel                  slog.Level
}

func Load() (Config, error) {
	cfg := Config{
		HTTPAddr:                  envString("HOOKRELAY_HTTP_ADDR", ":8080"),
		DatabaseURL:               envString("HOOKRELAY_DATABASE_URL", "postgres://hookrelay:hookrelay@localhost:5432/hookrelay?sslmode=disable"),
		Workers:                   envInt("HOOKRELAY_WORKERS", 8),
		Lease:                     envDuration("HOOKRELAY_LEASE", 90*time.Second),
		PollInterval:              envDuration("HOOKRELAY_POLL_INTERVAL", 500*time.Millisecond),
		MaxBodyBytes:              envInt64("HOOKRELAY_MAX_BODY_BYTES", 1<<20),
		MaxDeliveryTimeout:        envDuration("HOOKRELAY_MAX_DELIVERY_TIMEOUT", 30*time.Second),
		BulkheadPerEndpoint:       envInt("HOOKRELAY_BULKHEAD_PER_ENDPOINT", 4),
		BreakerConsecutiveFailure: envInt("HOOKRELAY_BREAKER_CONSECUTIVE_FAILURES", 5),
		BreakerFailureRatio:       envFloat("HOOKRELAY_BREAKER_FAILURE_RATIO", 0.5),
		BreakerMinRequests:        envInt("HOOKRELAY_BREAKER_MIN_REQUESTS", 10),
		BreakerWindow:             envInt("HOOKRELAY_BREAKER_WINDOW", 20),
		BreakerCooldown:           envDuration("HOOKRELAY_BREAKER_COOLDOWN", 30*time.Second),
		BackoffBase:               envDuration("HOOKRELAY_BACKOFF_BASE", time.Second),
		BackoffMax:                envDuration("HOOKRELAY_BACKOFF_MAX", 5*time.Minute),
		ShutdownTimeout:           envDuration("HOOKRELAY_SHUTDOWN_TIMEOUT", 40*time.Second),
		AutoMigrate:               envBool("HOOKRELAY_AUTO_MIGRATE", true),
	}
	level, err := parseLevel(envString("HOOKRELAY_LOG_LEVEL", "info"))
	if err != nil {
		return Config{}, err
	}
	cfg.LogLevel = level
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) Validate() error {
	if strings.TrimSpace(c.HTTPAddr) == "" {
		return fmt.Errorf("HOOKRELAY_HTTP_ADDR must not be empty")
	}
	if strings.TrimSpace(c.DatabaseURL) == "" {
		return fmt.Errorf("HOOKRELAY_DATABASE_URL must not be empty")
	}
	if c.Workers < 1 || c.Workers > 1024 {
		return fmt.Errorf("HOOKRELAY_WORKERS must be between 1 and 1024")
	}
	if c.Lease <= c.MaxDeliveryTimeout {
		return fmt.Errorf("HOOKRELAY_LEASE must exceed HOOKRELAY_MAX_DELIVERY_TIMEOUT")
	}
	if c.PollInterval < 50*time.Millisecond || c.PollInterval > 10*time.Second {
		return fmt.Errorf("HOOKRELAY_POLL_INTERVAL must be between 50ms and 10s")
	}
	if c.MaxBodyBytes < 1024 || c.MaxBodyBytes > 10<<20 {
		return fmt.Errorf("HOOKRELAY_MAX_BODY_BYTES must be between 1024 and 10485760")
	}
	if c.MaxDeliveryTimeout < time.Second || c.MaxDeliveryTimeout > 120*time.Second {
		return fmt.Errorf("HOOKRELAY_MAX_DELIVERY_TIMEOUT must be between 1s and 120s")
	}
	if c.BulkheadPerEndpoint < 1 || c.BulkheadPerEndpoint > 256 {
		return fmt.Errorf("HOOKRELAY_BULKHEAD_PER_ENDPOINT must be between 1 and 256")
	}
	if c.BreakerConsecutiveFailure < 1 {
		return fmt.Errorf("HOOKRELAY_BREAKER_CONSECUTIVE_FAILURES must be positive")
	}
	if c.BreakerFailureRatio <= 0 || c.BreakerFailureRatio > 1 {
		return fmt.Errorf("HOOKRELAY_BREAKER_FAILURE_RATIO must be in (0,1]")
	}
	if c.BreakerWindow < 1 || c.BreakerMinRequests < 1 || c.BreakerMinRequests > c.BreakerWindow {
		return fmt.Errorf("HOOKRELAY_BREAKER_MIN_REQUESTS must be between 1 and HOOKRELAY_BREAKER_WINDOW")
	}
	if c.BreakerCooldown <= 0 {
		return fmt.Errorf("HOOKRELAY_BREAKER_COOLDOWN must be positive")
	}
	if c.BackoffBase <= 0 || c.BackoffMax < c.BackoffBase {
		return fmt.Errorf("HOOKRELAY_BACKOFF_BASE must be positive and not exceed HOOKRELAY_BACKOFF_MAX")
	}
	if c.ShutdownTimeout < c.MaxDeliveryTimeout {
		return fmt.Errorf("HOOKRELAY_SHUTDOWN_TIMEOUT must be at least HOOKRELAY_MAX_DELIVERY_TIMEOUT")
	}
	return nil
}

func envString(key, fallback string) string {
	if value, ok := os.LookupEnv(key); ok {
		return strings.TrimSpace(value)
	}
	return fallback
}

func envInt(key string, fallback int) int {
	value, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(value) == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(strings.TrimSpace(value))
	if err != nil {
		return fallback
	}
	return parsed
}

func envInt64(key string, fallback int64) int64 {
	value, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(value) == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(strings.TrimSpace(value), 10, 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func envFloat(key string, fallback float64) float64 {
	value, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(value) == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func envDuration(key string, fallback time.Duration) time.Duration {
	value, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(value) == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(strings.TrimSpace(value))
	if err != nil {
		return fallback
	}
	return parsed
}

func envBool(key string, fallback bool) bool {
	value, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(value) == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(strings.TrimSpace(value))
	if err != nil {
		return fallback
	}
	return parsed
}

func parseLevel(value string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("invalid HOOKRELAY_LOG_LEVEL %q", value)
	}
}
