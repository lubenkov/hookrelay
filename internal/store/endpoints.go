package store

import (
	"context"
	"fmt"
	"strings"
	"time"
)

const endpointColumns = `id::text, name, url, primary_secret, secondary_secret, secondary_expires_at, max_attempts, timeout_ms, disabled, created_at, updated_at`

type Endpoint struct {
	ID                 string
	Name               string
	URL                string
	PrimarySecret      string
	SecondarySecret    *string
	SecondaryExpiresAt *time.Time
	MaxAttempts        int
	TimeoutMS          int
	Disabled           bool
	CreatedAt          time.Time
	UpdatedAt          time.Time
}

type EndpointInput struct {
	Name               string
	URL                string
	PrimarySecret      string
	SecondarySecret    string
	SecondaryExpiresAt *time.Time
	MaxAttempts        int
	TimeoutMS          int
}

type EndpointPatch struct {
	URL                *string
	PrimarySecret      *string
	SecondarySecret    *string
	SecondaryExpiresAt *time.Time
	MaxAttempts        *int
	TimeoutMS          *int
	Disabled           *bool
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanEndpoint(row rowScanner) (Endpoint, error) {
	var endpoint Endpoint
	err := row.Scan(
		&endpoint.ID,
		&endpoint.Name,
		&endpoint.URL,
		&endpoint.PrimarySecret,
		&endpoint.SecondarySecret,
		&endpoint.SecondaryExpiresAt,
		&endpoint.MaxAttempts,
		&endpoint.TimeoutMS,
		&endpoint.Disabled,
		&endpoint.CreatedAt,
		&endpoint.UpdatedAt,
	)
	return endpoint, err
}

func (s *Store) CreateEndpoint(ctx context.Context, input EndpointInput) (Endpoint, error) {
	if input.MaxAttempts == 0 {
		input.MaxAttempts = 8
	}
	if input.TimeoutMS == 0 {
		input.TimeoutMS = 30000
	}
	var secondary any
	var expires any
	if input.SecondarySecret != "" {
		secondary = input.SecondarySecret
		expires = input.SecondaryExpiresAt
	}
	row := s.Pool.QueryRow(ctx, `INSERT INTO endpoints (name, url, primary_secret, secondary_secret, secondary_expires_at, max_attempts, timeout_ms)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING `+endpointColumns,
		input.Name, input.URL, input.PrimarySecret, secondary, expires, input.MaxAttempts, input.TimeoutMS)
	endpoint, err := scanEndpoint(row)
	if err != nil {
		return Endpoint{}, fmt.Errorf("create endpoint: %w", mapError(err))
	}
	return endpoint, nil
}

func (s *Store) GetEndpoint(ctx context.Context, id string) (Endpoint, error) {
	row := s.Pool.QueryRow(ctx, `SELECT `+endpointColumns+` FROM endpoints WHERE id = $1::uuid`, id)
	endpoint, err := scanEndpoint(row)
	if err != nil {
		return Endpoint{}, fmt.Errorf("get endpoint: %w", mapError(err))
	}
	return endpoint, nil
}

func (s *Store) ListEndpoints(ctx context.Context, limit, offset int) ([]Endpoint, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+endpointColumns+` FROM endpoints ORDER BY created_at DESC, id LIMIT $1 OFFSET $2`, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list endpoints: %w", err)
	}
	defer rows.Close()
	endpoints := make([]Endpoint, 0)
	for rows.Next() {
		endpoint, err := scanEndpoint(rows)
		if err != nil {
			return nil, fmt.Errorf("scan endpoint: %w", err)
		}
		endpoints = append(endpoints, endpoint)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate endpoints: %w", err)
	}
	return endpoints, nil
}

func (s *Store) PatchEndpoint(ctx context.Context, id string, patch EndpointPatch) (Endpoint, error) {
	sets := []string{"updated_at = now()"}
	args := []any{id}
	add := func(expression string, value any) {
		args = append(args, value)
		sets = append(sets, fmt.Sprintf(expression, len(args)))
	}
	if patch.URL != nil {
		add("url = $%d", *patch.URL)
	}
	if patch.PrimarySecret != nil {
		add("primary_secret = $%d", *patch.PrimarySecret)
	}
	if patch.SecondarySecret != nil {
		if *patch.SecondarySecret == "" {
			sets = append(sets, "secondary_secret = NULL", "secondary_expires_at = NULL")
		} else {
			add("secondary_secret = $%d", *patch.SecondarySecret)
			if patch.SecondaryExpiresAt != nil {
				add("secondary_expires_at = $%d", *patch.SecondaryExpiresAt)
			}
		}
	} else if patch.SecondaryExpiresAt != nil {
		add("secondary_expires_at = $%d", *patch.SecondaryExpiresAt)
	}
	if patch.MaxAttempts != nil {
		add("max_attempts = $%d", *patch.MaxAttempts)
	}
	if patch.TimeoutMS != nil {
		add("timeout_ms = $%d", *patch.TimeoutMS)
	}
	if patch.Disabled != nil {
		add("disabled = $%d", *patch.Disabled)
	}
	query := "UPDATE endpoints SET " + strings.Join(sets, ", ") + " WHERE id = $1::uuid RETURNING " + endpointColumns
	row := s.Pool.QueryRow(ctx, query, args...)
	endpoint, err := scanEndpoint(row)
	if err != nil {
		return Endpoint{}, fmt.Errorf("patch endpoint: %w", mapError(err))
	}
	return endpoint, nil
}
