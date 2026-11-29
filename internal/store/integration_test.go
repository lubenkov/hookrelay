package store_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/lubenkov/hookrelay/internal/api"
	"github.com/lubenkov/hookrelay/internal/queue"
	"github.com/lubenkov/hookrelay/internal/store"
)

func testStore(t *testing.T) *store.Store {
	t.Helper()
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		t.Skip("DATABASE_URL is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	storage, err := store.Open(ctx, databaseURL)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := storage.Migrate(ctx); err != nil {
		storage.Close()
		t.Fatalf("migrate: %v", err)
	}
	if _, err := storage.Pool.Exec(ctx, `TRUNCATE delivery_attempts, deliveries, events, endpoints RESTART IDENTITY CASCADE`); err != nil {
		storage.Close()
		t.Fatalf("truncate: %v", err)
	}
	t.Cleanup(storage.Close)
	return storage
}

func createEndpoint(t *testing.T, storage *store.Store) store.Endpoint {
	t.Helper()
	endpoint, err := storage.CreateEndpoint(context.Background(), store.EndpointInput{
		Name:          fmt.Sprintf("endpoint-%d", time.Now().UnixNano()),
		URL:           "http://127.0.0.1:1/hook",
		PrimarySecret: "primary-secret-1234",
		MaxAttempts:   3,
		TimeoutMS:     1000,
	})
	if err != nil {
		t.Fatalf("create endpoint: %v", err)
	}
	return endpoint
}

func TestConcurrentClaimHasNoDuplicates(t *testing.T) {
	storage := testStore(t)
	endpoint := createEndpoint(t, storage)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := 0; i < 100; i++ {
		if _, err := storage.IngestEvent(ctx, endpoint.ID, fmt.Sprintf("key-%d", i), []byte(`{"ok":true}`), "application/json"); err != nil {
			t.Fatalf("ingest event %d: %v", i, err)
		}
	}
	claimer := queue.NewClaimer(storage.Pool, 30*time.Second)
	var mutex sync.Mutex
	claimed := make(map[string]int)
	errs := make(chan error, 8)
	var waitGroup sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			for {
				jobs, err := claimer.Claim(ctx, 5, nil)
				if err != nil {
					errs <- err
					return
				}
				if len(jobs) == 0 {
					return
				}
				mutex.Lock()
				for _, job := range jobs {
					claimed[job.DeliveryID]++
				}
				mutex.Unlock()
			}
		}()
	}
	waitGroup.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("claim: %v", err)
	}
	if len(claimed) != 100 {
		t.Fatalf("expected 100 distinct deliveries, got %d", len(claimed))
	}
	for id, count := range claimed {
		if count != 1 {
			t.Fatalf("delivery %s claimed %d times", id, count)
		}
	}
}

func TestIngestionIdempotencyConflict(t *testing.T) {
	storage := testStore(t)
	endpoint := createEndpoint(t, storage)
	waker := queue.NewWaker()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := api.New(storage, waker, logger, api.Options{MaxBodyBytes: 1 << 20, MaxDeliveryTimeout: 30 * time.Second})
	httpServer := httptest.NewServer(server.Handler())
	defer httpServer.Close()

	post := func(key string, payload []byte) (*http.Response, []byte) {
		t.Helper()
		request, err := http.NewRequestWithContext(context.Background(), http.MethodPost, httpServer.URL+"/v1/endpoints/"+endpoint.ID+"/events", bytes.NewReader(payload))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		request.Header.Set("Idempotency-Key", key)
		request.Header.Set("Content-Type", "application/json")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatalf("post event: %v", err)
		}
		defer func() { _ = response.Body.Close() }()
		body, err := io.ReadAll(response.Body)
		if err != nil {
			t.Fatalf("read response: %v", err)
		}
		return response, body
	}

	first, firstBody := post("order-42", []byte(`{"order_id":42}`))
	if first.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", first.StatusCode, firstBody)
	}
	var firstResult struct {
		EventID    string `json:"event_id"`
		DeliveryID string `json:"delivery_id"`
	}
	if err := json.Unmarshal(firstBody, &firstResult); err != nil {
		t.Fatalf("decode first response: %v", err)
	}
	second, secondBody := post("order-42", []byte(`{"order_id":42}`))
	if second.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", second.StatusCode, secondBody)
	}
	var secondResult struct {
		EventID    string `json:"event_id"`
		DeliveryID string `json:"delivery_id"`
		Duplicate  bool   `json:"duplicate"`
	}
	if err := json.Unmarshal(secondBody, &secondResult); err != nil {
		t.Fatalf("decode second response: %v", err)
	}
	if secondResult.EventID != firstResult.EventID || secondResult.DeliveryID != firstResult.DeliveryID || !secondResult.Duplicate {
		t.Fatalf("duplicate did not return original ids: %s", secondBody)
	}
	conflict, conflictBody := post("order-42", []byte(`{"order_id":43}`))
	if conflict.StatusCode != http.StatusConflict {
		t.Fatalf("expected 409, got %d: %s", conflict.StatusCode, conflictBody)
	}
}

func TestPayloadLargerThanOneMiB(t *testing.T) {
	storage := testStore(t)
	endpoint := createEndpoint(t, storage)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	payload := bytes.Repeat([]byte("x"), 1100*1024)
	result, err := storage.IngestEvent(ctx, endpoint.ID, "large-event", payload, "application/json")
	if err != nil {
		t.Fatalf("ingest large payload: %v", err)
	}
	var size int
	if err := storage.Pool.QueryRow(ctx, `SELECT octet_length(payload) FROM events WHERE id = $1::uuid`, result.EventID).Scan(&size); err != nil {
		t.Fatalf("query payload size: %v", err)
	}
	if size != len(payload) {
		t.Fatalf("expected %d bytes, got %d", len(payload), size)
	}
}

func TestExpiredLeaseIsRecoveredByAnotherWorker(t *testing.T) {
	storage := testStore(t)
	endpoint := createEndpoint(t, storage)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	result, err := storage.IngestEvent(ctx, endpoint.ID, "crash-key", []byte(`{"ok":true}`), "application/json")
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}
	firstClaimer := queue.NewClaimer(storage.Pool, time.Minute)
	firstJobs, err := firstClaimer.Claim(ctx, 1, nil)
	if err != nil {
		t.Fatalf("first claim: %v", err)
	}
	if len(firstJobs) != 1 || firstJobs[0].DeliveryID != result.DeliveryID {
		t.Fatalf("unexpected first claim: %+v", firstJobs)
	}
	if _, err := storage.Pool.Exec(ctx, `UPDATE deliveries SET locked_until = now() - interval '1 second' WHERE id = $1::uuid`, result.DeliveryID); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	secondClaimer := queue.NewClaimer(storage.Pool, time.Minute)
	secondJobs, err := secondClaimer.Claim(ctx, 1, nil)
	if err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if len(secondJobs) != 1 {
		t.Fatalf("expected recovered job, got %+v", secondJobs)
	}
	recovered := secondJobs[0]
	if recovered.DeliveryID != result.DeliveryID {
		t.Fatalf("expected delivery %s, got %s", result.DeliveryID, recovered.DeliveryID)
	}
	if recovered.LeaseToken == firstJobs[0].LeaseToken {
		t.Fatal("recovered job must have a new lease token")
	}
	if err := secondClaimer.RecordSuccess(ctx, recovered, http.StatusOK, 10*time.Millisecond); err != nil {
		t.Fatalf("record recovered delivery: %v", err)
	}
	if err := firstClaimer.RecordSuccess(ctx, firstJobs[0], http.StatusOK, 10*time.Millisecond); !errors.Is(err, queue.ErrLeaseLost) {
		t.Fatalf("expected stale worker to lose lease, got %v", err)
	}
	var status string
	if err := storage.Pool.QueryRow(ctx, `SELECT status FROM deliveries WHERE id = $1::uuid`, result.DeliveryID).Scan(&status); err != nil {
		t.Fatalf("query status: %v", err)
	}
	if status != "succeeded" {
		t.Fatalf("expected succeeded, got %s", status)
	}
}
