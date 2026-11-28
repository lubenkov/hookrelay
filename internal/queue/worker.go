package queue

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/lubenkov/hookrelay/internal/delivery"
	"github.com/lubenkov/hookrelay/internal/metrics"
)

type WorkerPoolConfig struct {
	Workers      int
	PollInterval time.Duration
	BackoffBase  time.Duration
	BackoffMax   time.Duration
}

type WorkerPool struct {
	config    WorkerPoolConfig
	claimer   *Claimer
	sender    *delivery.Sender
	breakers  *delivery.Breakers
	bulkheads *delivery.Bulkheads
	waker     *Waker
	logger    *slog.Logger
	metrics   *metrics.Metrics
}

func NewWorkerPool(config WorkerPoolConfig, claimer *Claimer, sender *delivery.Sender, breakers *delivery.Breakers, bulkheads *delivery.Bulkheads, waker *Waker, logger *slog.Logger, metricSet *metrics.Metrics) *WorkerPool {
	if config.Workers < 1 {
		config.Workers = 1
	}
	if config.PollInterval <= 0 {
		config.PollInterval = 500 * time.Millisecond
	}
	return &WorkerPool{
		config:    config,
		claimer:   claimer,
		sender:    sender,
		breakers:  breakers,
		bulkheads: bulkheads,
		waker:     waker,
		logger:    logger,
		metrics:   metricSet,
	}
}

func (p *WorkerPool) Run(ctx context.Context) {
	var waitGroup sync.WaitGroup
	waitGroup.Add(p.config.Workers)
	for i := 0; i < p.config.Workers; i++ {
		go func(workerID int) {
			defer waitGroup.Done()
			p.worker(ctx, workerID)
		}(i + 1)
	}
	waitGroup.Wait()
}

func (p *WorkerPool) worker(ctx context.Context, workerID int) {
	logger := p.logger.With("worker", workerID)
	for ctx.Err() == nil {
		excluded := p.breakers.OpenEndpoints()
		jobs, err := p.claimer.Claim(ctx, 1, excluded)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			logger.Error("claim deliveries", "error", err)
			p.wait(ctx)
			continue
		}
		if len(jobs) == 0 {
			p.wait(ctx)
			continue
		}
		p.process(jobs[0], logger)
	}
}

func (p *WorkerPool) process(job Job, logger *slog.Logger) {
	logger = logger.With("delivery_id", job.DeliveryID, "endpoint_id", job.EndpointID, "attempt", job.Attempt)
	if !p.bulkheads.TryAcquire(job.EndpointID) {
		p.deferJob(job, "bulkhead_saturated", logger)
		return
	}
	defer p.bulkheads.Release(job.EndpointID)
	if !p.breakers.Allow(job.EndpointID) {
		p.deferJob(job, "circuit_open", logger)
		return
	}
	attemptCtx, cancel := context.WithTimeout(context.Background(), job.Timeout)
	result, err := p.sender.Send(attemptCtx, delivery.Target{
		DeliveryID:         job.DeliveryID,
		EventID:            job.EventID,
		URL:                job.URL,
		PrimarySecret:      job.PrimarySecret,
		SecondarySecret:    dereference(job.SecondarySecret),
		SecondaryExpiresAt: job.SecondaryExpiresAt,
		Payload:            job.Payload,
		ContentType:        job.ContentType,
		Attempt:            job.Attempt,
		Timeout:            job.Timeout,
	})
	cancel()
	if err != nil {
		p.breakers.Failure(job.EndpointID)
		dead := job.Attempt >= job.MaxAttempts
		delay := delivery.FullJitter(job.Attempt, p.config.BackoffBase, p.config.BackoffMax, rand.Float64)
		nextAttempt := time.Now().Add(delay)
		recordCtx, recordCancel := context.WithTimeout(context.Background(), 10*time.Second)
		recordErr := p.claimer.RecordFailure(recordCtx, job, result.StatusCode, truncate(err.Error(), 2000), result.Duration, nextAttempt, dead)
		recordCancel()
		if recordErr != nil {
			logger.Error("record failed delivery", "error", recordErr)
			return
		}
		if p.metrics != nil {
			p.metrics.Attempt("failure", result.Duration)
			if dead {
				p.metrics.Delivery("dead")
			}
		}
		logger.Warn("delivery failed", "status_code", result.StatusCode, "duration", result.Duration, "dead", dead, "retry_at", nextAttempt, "error", err)
		return
	}
	p.breakers.Success(job.EndpointID)
	recordCtx, recordCancel := context.WithTimeout(context.Background(), 10*time.Second)
	recordErr := p.claimer.RecordSuccess(recordCtx, job, result.StatusCode, result.Duration)
	recordCancel()
	if recordErr != nil {
		logger.Error("record successful delivery", "error", recordErr)
		return
	}
	if p.metrics != nil {
		p.metrics.Attempt("success", result.Duration)
		p.metrics.Delivery("succeeded")
	}
	logger.Info("delivery succeeded", "status_code", result.StatusCode, "duration", result.Duration)
}

func (p *WorkerPool) deferJob(job Job, reason string, logger *slog.Logger) {
	delay := time.Second + time.Duration(rand.IntN(500))*time.Millisecond
	recordCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.claimer.Defer(recordCtx, job, time.Now().Add(delay), reason); err != nil {
		logger.Error("defer delivery", "reason", reason, "error", err)
		return
	}
	if p.metrics != nil {
		p.metrics.Deferred(reason)
	}
}

func (p *WorkerPool) wait(ctx context.Context) {
	timer := time.NewTimer(jitterDuration(p.config.PollInterval))
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	case <-p.waker.C():
	}
}

func jitterDuration(base time.Duration) time.Duration {
	factor := 0.75 + rand.Float64()*0.5
	return time.Duration(float64(base) * factor)
}

func dereference(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func truncate(value string, limit int) string {
	if len(value) <= limit {
		return value
	}
	return value[:limit]
}
