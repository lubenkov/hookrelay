package config

import (
	"testing"
	"time"
)

func validConfig() Config {
	return Config{
		HTTPAddr:                  ":8080",
		DatabaseURL:               "postgres://localhost/hookrelay",
		Workers:                   8,
		Lease:                     90 * time.Second,
		PollInterval:              500 * time.Millisecond,
		MaxBodyBytes:              1 << 20,
		MaxDeliveryTimeout:        30 * time.Second,
		BulkheadPerEndpoint:       4,
		BreakerConsecutiveFailure: 5,
		BreakerFailureRatio:       0.5,
		BreakerMinRequests:        10,
		BreakerWindow:             20,
		BreakerCooldown:           30 * time.Second,
		BackoffBase:               time.Second,
		BackoffMax:                5 * time.Minute,
		ShutdownTimeout:           40 * time.Second,
	}
}

func TestValidate(t *testing.T) {
	t.Parallel()
	if err := validConfig().Validate(); err != nil {
		t.Fatalf("valid config rejected: %v", err)
	}
	tests := []struct {
		name   string
		mutate func(*Config)
	}{
		{name: "lease shorter than timeout", mutate: func(c *Config) { c.Lease = 10 * time.Second }},
		{name: "shutdown shorter than timeout", mutate: func(c *Config) { c.ShutdownTimeout = time.Second }},
		{name: "zero workers", mutate: func(c *Config) { c.Workers = 0 }},
		{name: "invalid ratio", mutate: func(c *Config) { c.BreakerFailureRatio = 0 }},
		{name: "min requests exceeds window", mutate: func(c *Config) { c.BreakerMinRequests = 30 }},
		{name: "invalid backoff", mutate: func(c *Config) { c.BackoffMax = time.Millisecond }},
		{name: "body too small", mutate: func(c *Config) { c.MaxBodyBytes = 10 }},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			cfg := validConfig()
			test.mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
}

func TestLoadRejectsInvalidLogLevel(t *testing.T) {
	t.Setenv("HOOKRELAY_LOG_LEVEL", "verbose")
	if _, err := Load(); err == nil {
		t.Fatal("expected invalid log level error")
	}
}

func TestLoadRejectsZeroWorkers(t *testing.T) {
	t.Setenv("HOOKRELAY_WORKERS", "0")
	if _, err := Load(); err == nil {
		t.Fatal("expected invalid worker count error")
	}
}
