package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"runtime/pprof"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lubenkov/hookrelay/internal/api"
	"github.com/lubenkov/hookrelay/internal/delivery"
	"github.com/lubenkov/hookrelay/internal/metrics"
	"github.com/lubenkov/hookrelay/internal/queue"
	"github.com/lubenkov/hookrelay/internal/security"
	"github.com/lubenkov/hookrelay/internal/store"
)

type report struct {
	Events              int              `json:"events"`
	Workers             int              `json:"workers"`
	IngestConcurrency   int              `json:"ingest_concurrency"`
	ReceiverDelayMS     int64            `json:"receiver_delay_ms"`
	ErrorRate           float64          `json:"error_rate"`
	ThroughputPerSecond float64          `json:"throughput_events_per_second"`
	DurationSeconds     float64          `json:"duration_seconds"`
	EnqueueSeconds      float64          `json:"enqueue_seconds"`
	Latency             latencyReport    `json:"attempt_latency_ms"`
	Attempts            int64            `json:"attempts"`
	Statuses            map[string]int64 `json:"statuses"`
	ReceiverRequests    int64            `json:"receiver_requests"`
	ReceiverErrors      int64            `json:"receiver_errors"`
	AllocatedBytes      uint64           `json:"allocated_bytes_total"`
	AllocatedPerEvent   float64          `json:"allocated_bytes_per_event"`
	HeapAllocBytes      uint64           `json:"heap_alloc_bytes"`
	CPUProfile          string           `json:"cpu_profile,omitempty"`
	HeapProfile         string           `json:"heap_profile,omitempty"`
}

type latencyReport struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

type receiver struct {
	server  *http.Server
	address string
	hits    atomic.Int64
	errors  atomic.Int64
}

func main() {
	databaseURL := flag.String("database-url", os.Getenv("DATABASE_URL"), "PostgreSQL connection string")
	events := flag.Int("events", 5000, "number of measured events")
	warmup := flag.Int("warmup", 500, "number of warmup events")
	workers := flag.Int("workers", 16, "delivery workers")
	ingestConcurrency := flag.Int("ingest-concurrency", 16, "concurrent HTTP producers")
	delay := flag.Duration("delay", time.Millisecond, "mock receiver delay per request")
	errorRate := flag.Float64("error-rate", 0, "mock receiver error rate from 0 to 1")
	timeout := flag.Duration("timeout", 10*time.Second, "delivery timeout")
	maxAttempts := flag.Int("max-attempts", 5, "delivery max attempts")
	maxWait := flag.Duration("max-wait", 5*time.Minute, "maximum time to wait for completion")
	cpuProfile := flag.String("cpuprofile", "", "write CPU profile to file")
	heapProfile := flag.String("memprofile", "", "write heap profile to file")
	flag.Parse()
	if *databaseURL == "" {
		fmt.Fprintln(os.Stderr, "DATABASE_URL or -database-url is required")
		os.Exit(2)
	}
	if *events < 1 || *warmup < 0 || *workers < 1 || *ingestConcurrency < 1 {
		fmt.Fprintln(os.Stderr, "events, workers, and ingest-concurrency must be positive; warmup must be non-negative")
		os.Exit(2)
	}
	if *errorRate < 0 || *errorRate > 1 {
		fmt.Fprintln(os.Stderr, "error-rate must be between 0 and 1")
		os.Exit(2)
	}
	if *delay < 0 || *timeout <= 0 || *maxWait <= 0 || *maxAttempts < 1 {
		fmt.Fprintln(os.Stderr, "invalid timing or attempts flag")
		os.Exit(2)
	}
	result, err := run(*databaseURL, *events, *warmup, *workers, *ingestConcurrency, *delay, *errorRate, *timeout, *maxAttempts, *maxWait, *cpuProfile, *heapProfile)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	encoded, err := json.MarshalIndent(result, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(string(encoded))
}

func run(databaseURL string, events, warmup, workers, ingestConcurrency int, delay time.Duration, errorRate float64, timeout time.Duration, maxAttempts int, maxWait time.Duration, cpuProfile, heapProfile string) (report, error) {
	ctx, cancel := context.WithTimeout(context.Background(), maxWait+time.Minute)
	defer cancel()
	storage, err := store.Open(ctx, databaseURL)
	if err != nil {
		return report{}, err
	}
	defer storage.Close()
	if err := storage.Migrate(ctx); err != nil {
		return report{}, err
	}
	if _, err := storage.Pool.Exec(ctx, `TRUNCATE delivery_attempts, deliveries, events, endpoints RESTART IDENTITY CASCADE`); err != nil {
		return report{}, err
	}

	mock, err := startReceiver(delay, errorRate)
	if err != nil {
		return report{}, err
	}
	defer mock.close()
	endpoint, err := storage.CreateEndpoint(ctx, store.EndpointInput{
		Name:          fmt.Sprintf("bench-%d", time.Now().UnixNano()),
		URL:           mock.address,
		PrimarySecret: "bench-primary-secret-1234",
		MaxAttempts:   maxAttempts,
		TimeoutMS:     int(timeout.Milliseconds()),
	})
	if err != nil {
		return report{}, err
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	waker := queue.NewWaker()
	metricSet := metrics.New()
	breakers := delivery.NewBreakers(delivery.BreakerConfig{
		ConsecutiveFailures: 100,
		FailureRatio:        0.9,
		MinRequests:         100,
		Window:              100,
		Cooldown:            10 * time.Second,
	})
	bulkheads := delivery.NewBulkheads(workers)
	dialer := security.NewDialer(security.Policy{AllowLoopback: true}, timeout, nil)
	sender := delivery.NewSender(security.NewHTTPClient(dialer, timeout))
	claimer := queue.NewClaimer(storage.Pool, 2*timeout)
	pool := queue.NewWorkerPool(queue.WorkerPoolConfig{
		Workers:      workers,
		PollInterval: 100 * time.Millisecond,
		BackoffBase:  100 * time.Millisecond,
		BackoffMax:   time.Second,
	}, claimer, sender, breakers, bulkheads, waker, logger, metricSet)
	apiServer := api.New(storage, waker, logger, api.Options{
		MaxBodyBytes:       1 << 20,
		MaxDeliveryTimeout: 2 * timeout,
	})
	httpServer := httptest.NewServer(apiServer.Handler())
	defer httpServer.Close()

	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	workersDone := make(chan struct{})
	go func() {
		pool.Run(workerCtx)
		close(workersDone)
	}()
	defer func() {
		cancelWorkers()
		<-workersDone
	}()
	notifierCtx, cancelNotifier := context.WithCancel(context.Background())
	defer cancelNotifier()
	notifierDone := make(chan struct{})
	go func() {
		queue.NewNotifier(storage.Pool, waker, logger).Run(notifierCtx)
		close(notifierDone)
	}()
	defer func() {
		cancelNotifier()
		<-notifierDone
	}()

	if warmup > 0 {
		if err := produceAndWait(storage, httpServer.URL, endpoint.ID, warmup, ingestConcurrency, maxWait); err != nil {
			return report{}, fmt.Errorf("warmup: %w", err)
		}
	}
	if _, err := storage.Pool.Exec(ctx, `TRUNCATE delivery_attempts, deliveries, events RESTART IDENTITY`); err != nil {
		return report{}, err
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	stopCPU, err := startCPUProfile(cpuProfile)
	if err != nil {
		return report{}, err
	}
	started := time.Now()
	enqueueDuration, err := produce(httpServer.URL, endpoint.ID, events, ingestConcurrency)
	if err != nil {
		stopCPU()
		return report{}, err
	}
	if err := waitUntilTerminal(storage, maxWait); err != nil {
		stopCPU()
		return report{}, err
	}
	elapsed := time.Since(started)
	stopCPU()
	runtime.GC()
	runtime.ReadMemStats(&after)
	if err := writeHeapProfile(heapProfile); err != nil {
		return report{}, err
	}

	latencies, attempts, statuses, err := readResults(storage)
	if err != nil {
		return report{}, err
	}
	p50, p95, p99, maximum := percentiles(latencies)
	result := report{
		Events:              events,
		Workers:             workers,
		IngestConcurrency:   ingestConcurrency,
		ReceiverDelayMS:     delay.Milliseconds(),
		ErrorRate:           errorRate,
		ThroughputPerSecond: float64(events) / elapsed.Seconds(),
		DurationSeconds:     elapsed.Seconds(),
		EnqueueSeconds:      enqueueDuration.Seconds(),
		Latency: latencyReport{
			P50: milliseconds(p50),
			P95: milliseconds(p95),
			P99: milliseconds(p99),
			Max: milliseconds(maximum),
		},
		Attempts:          attempts,
		Statuses:          statuses,
		ReceiverRequests:  mock.hits.Load(),
		ReceiverErrors:    mock.errors.Load(),
		AllocatedBytes:    after.TotalAlloc - before.TotalAlloc,
		AllocatedPerEvent: float64(after.TotalAlloc-before.TotalAlloc) / float64(events),
		HeapAllocBytes:    after.HeapAlloc,
		CPUProfile:        cpuProfile,
		HeapProfile:       heapProfile,
	}
	return result, nil
}

func produceAndWait(storage *store.Store, apiURL, endpointID string, events, concurrency int, maxWait time.Duration) error {
	if _, err := produce(apiURL, endpointID, events, concurrency); err != nil {
		return err
	}
	return waitUntilTerminal(storage, maxWait)
}

func produce(apiURL, endpointID string, events, concurrency int) (time.Duration, error) {
	client := &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     30 * time.Second,
		},
	}
	runID := time.Now().UnixNano()
	indices := make(chan int)
	errs := make(chan error, concurrency)
	var waitGroup sync.WaitGroup
	started := time.Now()
	for producer := 0; producer < concurrency; producer++ {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			for index := range indices {
				body := []byte(fmt.Sprintf(`{"event":%d,"run":%d}`, index, runID))
				request, err := http.NewRequest(http.MethodPost, apiURL+"/v1/endpoints/"+endpointID+"/events", bytes.NewReader(body))
				if err != nil {
					errs <- err
					return
				}
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set("Idempotency-Key", fmt.Sprintf("bench-%d-%d", runID, index))
				response, err := client.Do(request)
				if err != nil {
					errs <- err
					return
				}
				_, readErr := io.Copy(io.Discard, response.Body)
				_ = response.Body.Close()
				if readErr != nil {
					errs <- readErr
					return
				}
				if response.StatusCode != http.StatusAccepted && response.StatusCode != http.StatusOK {
					errs <- fmt.Errorf("unexpected ingestion status %d", response.StatusCode)
					return
				}
			}
		}()
	}
	for index := 0; index < events; index++ {
		indices <- index
	}
	close(indices)
	waitGroup.Wait()
	close(errs)
	for err := range errs {
		return time.Since(started), err
	}
	return time.Since(started), nil
}

func waitUntilTerminal(storage *store.Store, maxWait time.Duration) error {
	deadline := time.Now().Add(maxWait)
	for {
		var pending int64
		if err := storage.Pool.QueryRow(context.Background(), `SELECT count(*) FROM deliveries WHERE status IN ('pending', 'processing')`).Scan(&pending); err != nil {
			return err
		}
		if pending == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out with %d deliveries not terminal", pending)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func readResults(storage *store.Store) ([]int64, int64, map[string]int64, error) {
	rows, err := storage.Pool.Query(context.Background(), `SELECT duration_us FROM delivery_attempts ORDER BY duration_us`)
	if err != nil {
		return nil, 0, nil, err
	}
	defer rows.Close()
	latencies := make([]int64, 0)
	for rows.Next() {
		var duration int64
		if err := rows.Scan(&duration); err != nil {
			return nil, 0, nil, err
		}
		latencies = append(latencies, duration)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, nil, err
	}
	statusRows, err := storage.Pool.Query(context.Background(), `SELECT status, count(*) FROM deliveries GROUP BY status`)
	if err != nil {
		return nil, 0, nil, err
	}
	defer statusRows.Close()
	statuses := make(map[string]int64)
	for statusRows.Next() {
		var status string
		var count int64
		if err := statusRows.Scan(&status, &count); err != nil {
			return nil, 0, nil, err
		}
		statuses[status] = count
	}
	if err := statusRows.Err(); err != nil {
		return nil, 0, nil, err
	}
	return latencies, int64(len(latencies)), statuses, nil
}

func percentiles(values []int64) (int64, int64, int64, int64) {
	if len(values) == 0 {
		return 0, 0, 0, 0
	}
	sorted := append([]int64(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	return percentile(sorted, 0.50), percentile(sorted, 0.95), percentile(sorted, 0.99), sorted[len(sorted)-1]
}

func percentile(sorted []int64, fraction float64) int64 {
	index := int(math.Ceil(fraction*float64(len(sorted)))) - 1
	if index < 0 {
		return sorted[0]
	}
	if index >= len(sorted) {
		return sorted[len(sorted)-1]
	}
	return sorted[index]
}

func milliseconds(microseconds int64) float64 {
	return float64(microseconds) / 1000
}

func startReceiver(delay time.Duration, errorRate float64) (*receiver, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	mock := &receiver{address: "http://" + listener.Addr().String()}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if delay > 0 {
			time.Sleep(delay)
		}
		hit := mock.hits.Add(1)
		if errorRate > 0 && float64(hit%1000) < errorRate*1000 {
			mock.errors.Add(1)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mock.server = &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	go func() {
		_ = mock.server.Serve(listener)
	}()
	return mock, nil
}

func (r *receiver) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = r.server.Shutdown(ctx)
}

func startCPUProfile(path string) (func(), error) {
	if path == "" {
		return func() {}, nil
	}
	file, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	if err := pprof.StartCPUProfile(file); err != nil {
		_ = file.Close()
		return nil, err
	}
	return func() {
		pprof.StopCPUProfile()
		_ = file.Close()
	}, nil
}

func writeHeapProfile(path string) error {
	if path == "" {
		return nil
	}
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	if err := pprof.WriteHeapProfile(file); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}
