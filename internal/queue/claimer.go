package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrLeaseLost = errors.New("delivery lease lost")

type Job struct {
	DeliveryID         string
	EventID            string
	EndpointID         string
	URL                string
	PrimarySecret      string
	SecondarySecret    *string
	SecondaryExpiresAt *time.Time
	Payload            []byte
	ContentType        string
	Attempt            int
	MaxAttempts        int
	Timeout            time.Duration
	LeaseToken         string
}

type Claimer struct {
	pool  *pgxpool.Pool
	lease time.Duration
}

func NewClaimer(pool *pgxpool.Pool, lease time.Duration) *Claimer {
	return &Claimer{pool: pool, lease: lease}
}

func (c *Claimer) Claim(ctx context.Context, limit int, excludedEndpoints []string) ([]Job, error) {
	if limit < 1 {
		return nil, nil
	}
	if excludedEndpoints == nil {
		excludedEndpoints = []string{}
	}
	rows, err := c.pool.Query(ctx, `WITH candidates AS (
		SELECT d.id
		FROM deliveries d
		JOIN endpoints ep ON ep.id = d.endpoint_id
		WHERE ep.disabled = false
		  AND (
			(d.status = 'pending' AND d.next_attempt_at <= now())
			OR (d.status = 'processing' AND d.locked_until IS NOT NULL AND d.locked_until <= now())
		  )
		  AND NOT (d.endpoint_id = ANY($3::uuid[]))
		ORDER BY d.next_attempt_at, d.id
		FOR UPDATE OF d SKIP LOCKED
		LIMIT $1
	), claimed AS (
		UPDATE deliveries d
		SET status = 'processing',
			locked_until = now() + make_interval(secs => $2),
			lease_token = gen_random_uuid(),
			updated_at = now()
		FROM candidates c
		WHERE d.id = c.id
		RETURNING d.id, d.event_id, d.endpoint_id, d.attempts, d.max_attempts, d.lease_token
	)
	SELECT c.id::text, c.event_id::text, c.endpoint_id::text,
		e.payload, e.content_type, ep.url, ep.primary_secret,
		ep.secondary_secret, ep.secondary_expires_at, ep.timeout_ms,
		c.attempts + 1, c.max_attempts, c.lease_token::text
	FROM claimed c
	JOIN events e ON e.id = c.event_id
	JOIN endpoints ep ON ep.id = c.endpoint_id`, limit, c.lease.Seconds(), excludedEndpoints)
	if err != nil {
		return nil, fmt.Errorf("claim deliveries: %w", err)
	}
	defer rows.Close()
	jobs := make([]Job, 0, limit)
	for rows.Next() {
		var job Job
		var timeoutMS int
		if err := rows.Scan(
			&job.DeliveryID,
			&job.EventID,
			&job.EndpointID,
			&job.Payload,
			&job.ContentType,
			&job.URL,
			&job.PrimarySecret,
			&job.SecondarySecret,
			&job.SecondaryExpiresAt,
			&timeoutMS,
			&job.Attempt,
			&job.MaxAttempts,
			&job.LeaseToken,
		); err != nil {
			return nil, fmt.Errorf("scan claimed delivery: %w", err)
		}
		job.Timeout = time.Duration(timeoutMS) * time.Millisecond
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate claimed deliveries: %w", err)
	}
	return jobs, nil
}

func (c *Claimer) RecordSuccess(ctx context.Context, job Job, statusCode int, duration time.Duration) error {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin success record: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()
	tag, err := tx.Exec(ctx, `UPDATE deliveries
		SET status = 'succeeded', attempts = $2, locked_until = NULL, lease_token = NULL,
			last_error = NULL, updated_at = now()
		WHERE id = $1::uuid AND lease_token = $3::uuid AND status = 'processing'`,
		job.DeliveryID, job.Attempt, job.LeaseToken)
	if err != nil {
		return fmt.Errorf("mark delivery succeeded: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	if _, err := tx.Exec(ctx, `INSERT INTO delivery_attempts (delivery_id, attempt, status_code, duration_us)
		VALUES ($1::uuid, $2, $3, $4)`, job.DeliveryID, job.Attempt, statusCode, duration.Microseconds()); err != nil {
		return fmt.Errorf("record successful attempt: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit success record: %w", err)
	}
	return nil
}

func (c *Claimer) RecordFailure(ctx context.Context, job Job, statusCode int, message string, duration time.Duration, nextAttempt time.Time, dead bool) error {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin failure record: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()
	status := "pending"
	if dead {
		status = "dead"
	}
	tag, err := tx.Exec(ctx, `UPDATE deliveries
		SET status = $2, attempts = $3, locked_until = NULL, lease_token = NULL,
			last_error = $4, next_attempt_at = $5, updated_at = now()
		WHERE id = $1::uuid AND lease_token = $6::uuid AND status = 'processing'`,
		job.DeliveryID, status, job.Attempt, message, nextAttempt, job.LeaseToken)
	if err != nil {
		return fmt.Errorf("mark delivery failed: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	if _, err := tx.Exec(ctx, `INSERT INTO delivery_attempts (delivery_id, attempt, status_code, error, duration_us)
		VALUES ($1::uuid, $2, $3, $4, $5)`, job.DeliveryID, job.Attempt, nullableStatus(statusCode), message, duration.Microseconds()); err != nil {
		return fmt.Errorf("record failed attempt: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit failure record: %w", err)
	}
	return nil
}

func (c *Claimer) Defer(ctx context.Context, job Job, nextAttempt time.Time, reason string) error {
	tag, err := c.pool.Exec(ctx, `UPDATE deliveries
		SET status = 'pending', next_attempt_at = $2, locked_until = NULL, lease_token = NULL,
			last_error = $3, updated_at = now()
		WHERE id = $1::uuid AND lease_token = $4::uuid AND status = 'processing'`,
		job.DeliveryID, nextAttempt, reason, job.LeaseToken)
	if err != nil {
		return fmt.Errorf("defer delivery: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

func nullableStatus(code int) any {
	if code == 0 {
		return nil
	}
	return code
}
