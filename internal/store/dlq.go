package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type DeadDelivery struct {
	DeliveryID  string
	EventID     string
	EndpointID  string
	Endpoint    string
	Attempts    int
	MaxAttempts int
	LastError   string
	UpdatedAt   time.Time
}

func (s *Store) ListDead(ctx context.Context, limit, offset int) ([]DeadDelivery, error) {
	rows, err := s.Pool.Query(ctx, `SELECT d.id::text, d.event_id::text, d.endpoint_id::text, e.name,
		d.attempts, d.max_attempts, COALESCE(d.last_error, ''), d.updated_at
		FROM deliveries d
		JOIN endpoints e ON e.id = d.endpoint_id
		WHERE d.status = 'dead'
		ORDER BY d.updated_at DESC, d.id
		LIMIT $1 OFFSET $2`, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list dead deliveries: %w", err)
	}
	defer rows.Close()
	items := make([]DeadDelivery, 0)
	for rows.Next() {
		var item DeadDelivery
		if err := rows.Scan(&item.DeliveryID, &item.EventID, &item.EndpointID, &item.Endpoint, &item.Attempts, &item.MaxAttempts, &item.LastError, &item.UpdatedAt); err != nil {
			return nil, fmt.Errorf("scan dead delivery: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate dead deliveries: %w", err)
	}
	return items, nil
}

func (s *Store) ReplayDelivery(ctx context.Context, deliveryID string) error {
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin replay: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()
	tag, err := tx.Exec(ctx, `UPDATE deliveries
		SET status = 'pending', attempts = 0, next_attempt_at = now(), locked_until = NULL, lease_token = NULL, last_error = NULL, updated_at = now()
		WHERE id = $1::uuid AND status = 'dead'`, deliveryID)
	if err != nil {
		return fmt.Errorf("replay delivery: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	if _, err := tx.Exec(ctx, `SELECT pg_notify('hookrelay_deliveries', $1)`, deliveryID); err != nil {
		return fmt.Errorf("notify replay: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit replay: %w", err)
	}
	return nil
}

func (s *Store) ReplayBatch(ctx context.Context, deliveryIDs []string) (int64, error) {
	if len(deliveryIDs) == 0 {
		return 0, nil
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin batch replay: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()
	tag, err := tx.Exec(ctx, `UPDATE deliveries
		SET status = 'pending', attempts = 0, next_attempt_at = now(), locked_until = NULL, lease_token = NULL, last_error = NULL, updated_at = now()
		WHERE id = ANY($1::uuid[]) AND status = 'dead'`, deliveryIDs)
	if err != nil {
		return 0, fmt.Errorf("replay batch: %w", err)
	}
	count := tag.RowsAffected()
	if count > 0 {
		if _, err := tx.Exec(ctx, `SELECT pg_notify('hookrelay_deliveries', 'batch')`); err != nil {
			return 0, fmt.Errorf("notify batch replay: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit batch replay: %w", err)
	}
	return count, nil
}

func (s *Store) QueueDepth(ctx context.Context) (map[string]int64, error) {
	rows, err := s.Pool.Query(ctx, `SELECT status, count(*) FROM deliveries GROUP BY status`)
	if err != nil {
		return nil, fmt.Errorf("query queue depth: %w", err)
	}
	defer rows.Close()
	depth := make(map[string]int64)
	for rows.Next() {
		var status string
		var count int64
		if err := rows.Scan(&status, &count); err != nil {
			return nil, fmt.Errorf("scan queue depth: %w", err)
		}
		depth[status] = count
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate queue depth: %w", err)
	}
	return depth, nil
}

func isNoRows(err error) bool {
	return errors.Is(err, pgx.ErrNoRows)
}
