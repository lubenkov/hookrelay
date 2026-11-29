package delivery

import (
	"testing"
	"time"
)

func TestBreakerConsecutiveFailuresAndHalfOpen(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0)
	breaker := newBreaker(BreakerConfig{
		ConsecutiveFailures: 2,
		FailureRatio:        1,
		MinRequests:         10,
		Window:              10,
		Cooldown:            30 * time.Second,
	}, func() time.Time { return now })

	if !breaker.Allow() {
		t.Fatal("closed breaker must allow requests")
	}
	breaker.Failure()
	if breaker.State() != BreakerClosed {
		t.Fatalf("expected closed after one failure, got %v", breaker.State())
	}
	breaker.Failure()
	if breaker.State() != BreakerOpen {
		t.Fatalf("expected open after two failures, got %v", breaker.State())
	}
	if breaker.Allow() {
		t.Fatal("open breaker must reject requests")
	}
	now = now.Add(30 * time.Second)
	if !breaker.Allow() {
		t.Fatal("breaker must allow one half-open probe after cooldown")
	}
	if breaker.Allow() {
		t.Fatal("half-open breaker must allow only one probe")
	}
	breaker.Success()
	if breaker.State() != BreakerClosed {
		t.Fatalf("expected closed after successful probe, got %v", breaker.State())
	}
	if !breaker.Allow() {
		t.Fatal("closed breaker must allow after successful probe")
	}
}

func TestBreakerHalfOpenFailureReopens(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0)
	breaker := newBreaker(BreakerConfig{
		ConsecutiveFailures: 1,
		FailureRatio:        1,
		MinRequests:         1,
		Window:              1,
		Cooldown:            time.Minute,
	}, func() time.Time { return now })
	breaker.Failure()
	now = now.Add(time.Minute)
	if !breaker.Allow() {
		t.Fatal("expected half-open probe")
	}
	breaker.Failure()
	if breaker.State() != BreakerOpen {
		t.Fatalf("expected open after failed probe, got %v", breaker.State())
	}
	if breaker.Allow() {
		t.Fatal("expected cooldown reset after failed probe")
	}
}

func TestBreakerFailureRatio(t *testing.T) {
	t.Parallel()
	now := time.Now()
	breaker := newBreaker(BreakerConfig{
		ConsecutiveFailures: 100,
		FailureRatio:        0.5,
		MinRequests:         4,
		Window:              10,
		Cooldown:            time.Second,
	}, func() time.Time { return now })
	breaker.Success()
	breaker.Failure()
	breaker.Failure()
	breaker.Failure()
	if breaker.State() != BreakerOpen {
		t.Fatalf("expected ratio threshold to open breaker, got %v", breaker.State())
	}
}

func TestBreakersIsolateEndpoints(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700000000, 0)
	breakers := newBreakers(BreakerConfig{
		ConsecutiveFailures: 1,
		FailureRatio:        1,
		MinRequests:         1,
		Window:              1,
		Cooldown:            time.Minute,
	}, func() time.Time { return now })
	breakers.Failure("endpoint-a")
	if breakers.State("endpoint-a") != BreakerOpen {
		t.Fatal("endpoint-a should be open")
	}
	if !breakers.Allow("endpoint-b") {
		t.Fatal("endpoint-b must remain independent and closed")
	}
	open := breakers.OpenEndpoints()
	if len(open) != 1 || open[0] != "endpoint-a" {
		t.Fatalf("unexpected open endpoints: %v", open)
	}
	if breakers.OpenCount() != 1 {
		t.Fatalf("unexpected open count: %d", breakers.OpenCount())
	}
	now = now.Add(time.Minute)
	if open := breakers.OpenEndpoints(); len(open) != 0 {
		t.Fatalf("endpoint must be claimable after cooldown: %v", open)
	}
	if breakers.OpenCount() != 0 {
		t.Fatalf("open count must drop after cooldown: %d", breakers.OpenCount())
	}
	if !breakers.Allow("endpoint-a") {
		t.Fatal("expected one probe after cooldown")
	}
	if open := breakers.OpenEndpoints(); len(open) != 1 || open[0] != "endpoint-a" {
		t.Fatalf("probe in flight must exclude endpoint: %v", open)
	}
	if breakers.Allow("endpoint-a") {
		t.Fatal("only one half-open probe is allowed")
	}
	breakers.Success("endpoint-a")
	if open := breakers.OpenEndpoints(); len(open) != 0 {
		t.Fatalf("successful probe must close breaker: %v", open)
	}
}
