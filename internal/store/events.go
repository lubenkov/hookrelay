package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
)

type IngestResult struct {
	EventID    string
	DeliveryID string
	Duplicate  bool
}

func (s *Store) IngestEvent(ctx context.Context, endpointID, idempotencyKey string, payload []byte, contentType string) (IngestResult, error) {
	digest := sha256.Sum256(payload)
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return IngestResult{}, fmt.Errorf("begin ingest: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var maxAttempts int
	var disabled bool
	if err := tx.QueryRow(ctx, `SELECT max_attempts, disabled FROM endpoints WHERE id = $1::uuid FOR SHARE`, endpointID).Scan(&maxAttempts, &disabled); err != nil {
		return IngestResult{}, fmt.Errorf("lock endpoint: %w", mapError(err))
	}
	if disabled {
		return IngestResult{}, ErrEndpointDisabled
	}

	var eventID string
	err = tx.QueryRow(ctx, `INSERT INTO events (endpoint_id, idempotency_key, payload, payload_sha256, content_type)
		VALUES ($1::uuid, $2, $3, $4, $5)
		ON CONFLICT (endpoint_id, idempotency_key) DO NOTHING
		RETURNING id::text`,
		endpointID, idempotencyKey, payload, digest[:], contentType).Scan(&eventID)
	if err == nil {
		var deliveryID string
		if err := tx.QueryRow(ctx, `INSERT INTO deliveries (event_id, endpoint_id, max_attempts)
			VALUES ($1::uuid, $2::uuid, $3) RETURNING id::text`, eventID, endpointID, maxAttempts).Scan(&deliveryID); err != nil {
			return IngestResult{}, fmt.Errorf("create delivery: %w", err)
		}
		if _, err := tx.Exec(ctx, `SELECT pg_notify('hookrelay_deliveries', $1)`, eventID); err != nil {
			return IngestResult{}, fmt.Errorf("notify delivery: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return IngestResult{}, fmt.Errorf("commit ingest: %w", err)
		}
		return IngestResult{EventID: eventID, DeliveryID: deliveryID}, nil
	}
	if !isNoRows(err) {
		return IngestResult{}, fmt.Errorf("insert event: %w", mapError(err))
	}

	var storedHash []byte
	if err := tx.QueryRow(ctx, `SELECT id::text, payload_sha256 FROM events WHERE endpoint_id = $1::uuid AND idempotency_key = $2`, endpointID, idempotencyKey).Scan(&eventID, &storedHash); err != nil {
		return IngestResult{}, fmt.Errorf("load duplicate event: %w", mapError(err))
	}
	if !bytes.Equal(storedHash, digest[:]) {
		return IngestResult{}, ErrIdempotencyConflict
	}
	var deliveryID string
	if err := tx.QueryRow(ctx, `SELECT id::text FROM deliveries WHERE event_id = $1::uuid`, eventID).Scan(&deliveryID); err != nil {
		return IngestResult{}, fmt.Errorf("load duplicate delivery: %w", mapError(err))
	}
	if err := tx.Commit(ctx); err != nil {
		return IngestResult{}, fmt.Errorf("commit duplicate ingest: %w", err)
	}
	return IngestResult{EventID: eventID, DeliveryID: deliveryID, Duplicate: true}, nil
}
