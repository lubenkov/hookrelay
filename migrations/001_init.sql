CREATE TABLE endpoints (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name text NOT NULL UNIQUE CHECK (length(name) BETWEEN 1 AND 100),
    url text NOT NULL CHECK (length(url) <= 2048),
    primary_secret text NOT NULL CHECK (length(primary_secret) >= 16),
    secondary_secret text,
    secondary_expires_at timestamptz,
    max_attempts integer NOT NULL DEFAULT 8 CHECK (max_attempts BETWEEN 1 AND 100),
    timeout_ms integer NOT NULL DEFAULT 30000 CHECK (timeout_ms BETWEEN 100 AND 120000),
    disabled boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((secondary_secret IS NULL) = (secondary_expires_at IS NULL))
);

CREATE TABLE events (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    endpoint_id uuid NOT NULL REFERENCES endpoints (id) ON DELETE CASCADE,
    idempotency_key text NOT NULL CHECK (length(idempotency_key) BETWEEN 1 AND 255),
    payload bytea NOT NULL CHECK (octet_length(payload) <= 1048576),
    payload_sha256 bytea NOT NULL CHECK (octet_length(payload_sha256) = 32),
    content_type text NOT NULL DEFAULT 'application/json',
    received_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (endpoint_id, idempotency_key)
);

CREATE INDEX events_endpoint_received_idx ON events (endpoint_id, received_at DESC);

CREATE TABLE deliveries (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id uuid NOT NULL UNIQUE REFERENCES events (id) ON DELETE CASCADE,
    endpoint_id uuid NOT NULL REFERENCES endpoints (id) ON DELETE CASCADE,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'processing', 'succeeded', 'dead')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts integer NOT NULL CHECK (max_attempts BETWEEN 1 AND 100),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    locked_until timestamptz,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK (attempts <= max_attempts)
);

CREATE INDEX deliveries_claim_idx ON deliveries (next_attempt_at, id)
    WHERE status IN ('pending', 'processing');

CREATE INDEX deliveries_endpoint_idx ON deliveries (endpoint_id, status);

CREATE INDEX deliveries_dead_idx ON deliveries (updated_at DESC)
    WHERE status = 'dead';

CREATE TABLE delivery_attempts (
    id bigserial PRIMARY KEY,
    delivery_id uuid NOT NULL REFERENCES deliveries (id) ON DELETE CASCADE,
    attempt integer NOT NULL,
    status_code integer,
    error text,
    duration_us bigint NOT NULL DEFAULT 0 CHECK (duration_us >= 0),
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX delivery_attempts_delivery_idx ON delivery_attempts (delivery_id, created_at DESC);
