package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/lubenkov/hookrelay/internal/api"
	"github.com/lubenkov/hookrelay/internal/config"
	"github.com/lubenkov/hookrelay/internal/delivery"
	"github.com/lubenkov/hookrelay/internal/metrics"
	"github.com/lubenkov/hookrelay/internal/queue"
	"github.com/lubenkov/hookrelay/internal/security"
	"github.com/lubenkov/hookrelay/internal/store"
)

var version = "dev"

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config: %v\n", err)
		os.Exit(1)
	}
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel})).With("service", "hookrelay", "version", version)
	slog.SetDefault(logger)
	if err := run(cfg, logger); err != nil {
		logger.Error("service stopped", "error", err)
		os.Exit(1)
	}
}

func run(cfg config.Config, logger *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	startupCtx, startupCancel := context.WithTimeout(ctx, 30*time.Second)
	storage, err := store.Open(startupCtx, cfg.DatabaseURL)
	if err != nil {
		startupCancel()
		return err
	}
	defer storage.Close()
	if cfg.AutoMigrate {
		if err := storage.Migrate(startupCtx); err != nil {
			startupCancel()
			return err
		}
	}
	startupCancel()

	metricSet := metrics.New()
	waker := queue.NewWaker()
	breakers := delivery.NewBreakers(delivery.BreakerConfig{
		ConsecutiveFailures: cfg.BreakerConsecutiveFailure,
		FailureRatio:        cfg.BreakerFailureRatio,
		MinRequests:         cfg.BreakerMinRequests,
		Window:              cfg.BreakerWindow,
		Cooldown:            cfg.BreakerCooldown,
	})
	bulkheads := delivery.NewBulkheads(cfg.BulkheadPerEndpoint)
	dialer := security.NewDialer(security.Policy{}, cfg.MaxDeliveryTimeout, metricSet.SSRFBlocked)
	sender := delivery.NewSender(security.NewHTTPClient(dialer, cfg.MaxDeliveryTimeout))
	claimer := queue.NewClaimer(storage.Pool, cfg.Lease)
	workers := queue.NewWorkerPool(queue.WorkerPoolConfig{
		Workers:      cfg.Workers,
		PollInterval: cfg.PollInterval,
		BackoffBase:  cfg.BackoffBase,
		BackoffMax:   cfg.BackoffMax,
	}, claimer, sender, breakers, bulkheads, waker, logger.With("component", "worker"), metricSet)
	notifier := queue.NewNotifier(storage.Pool, waker, logger.With("component", "notifier"))
	apiServer := api.New(storage, waker, logger, api.Options{
		MaxBodyBytes:       cfg.MaxBodyBytes,
		MaxDeliveryTimeout: cfg.MaxDeliveryTimeout,
		MetricsHandler:     metricSet.Handler(),
	})
	metricSet.Registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "hookrelay_circuit_breakers_open",
		Help: "Endpoints whose circuit breaker is currently open.",
	}, func() float64 {
		return float64(breakers.OpenCount())
	}))

	listener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.HTTPAddr, err)
	}
	httpServer := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           apiServer.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	workersDone := make(chan struct{})
	go func() {
		workers.Run(workerCtx)
		close(workersDone)
	}()
	notifierCtx, cancelNotifier := context.WithCancel(context.Background())
	notifierDone := make(chan struct{})
	go func() {
		notifier.Run(notifierCtx)
		close(notifierDone)
	}()
	samplerCtx, cancelSampler := context.WithCancel(context.Background())
	go sampleQueueDepth(samplerCtx, storage, metricSet, logger.With("component", "queue_depth"))

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- httpServer.Serve(listener)
	}()
	logger.Info("http server listening", "addr", listener.Addr().String(), "workers", cfg.Workers)

	var runErr error
	select {
	case <-ctx.Done():
		logger.Info("shutdown signal received")
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			runErr = err
			logger.Error("http server failed", "error", err)
		}
	}

	httpShutdownCtx, httpShutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := httpServer.Shutdown(httpShutdownCtx); err != nil {
		_ = httpServer.Close()
		logger.Warn("http shutdown incomplete", "error", err)
	}
	httpShutdownCancel()
	cancelWorkers()
	cancelNotifier()
	cancelSampler()

	drainCtx, drainCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	select {
	case <-workersDone:
		logger.Info("delivery workers drained")
	case <-drainCtx.Done():
		logger.Warn("delivery drain timed out", "timeout", cfg.ShutdownTimeout)
	}
	select {
	case <-notifierDone:
	case <-drainCtx.Done():
		logger.Warn("notifier did not stop", "timeout", cfg.ShutdownTimeout)
	}
	drainCancel()
	return runErr
}

func sampleQueueDepth(ctx context.Context, storage *store.Store, metricSet *metrics.Metrics, logger *slog.Logger) {
	update := func() {
		queryCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		depth, err := storage.QueueDepth(queryCtx)
		if err != nil {
			if ctx.Err() == nil {
				logger.Warn("sample queue depth", "error", err)
			}
			return
		}
		metricSet.SetQueueDepth(depth)
	}
	update()
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			update()
		}
	}
}
