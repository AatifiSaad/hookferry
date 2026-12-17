CREATE TABLE accounts (
    id           uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    name         text        NOT NULL,
    -- Only a SHA-256 hash is stored, so a database leak does not expose API keys.
    api_key_hash bytea       NOT NULL UNIQUE,
    created_at   timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE endpoints (
    id          uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id  uuid        NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    url         text        NOT NULL,
    secret      text        NOT NULL,
    -- An empty array means "send me every event type".
    event_types text[]      NOT NULL DEFAULT '{}',
    active      boolean     NOT NULL DEFAULT true,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX endpoints_account_active ON endpoints (account_id) WHERE active;

CREATE TABLE events (
    id              uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id      uuid        NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    type            text        NOT NULL,
    payload         jsonb       NOT NULL,
    idempotency_key text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    -- NULL keys never conflict with each other, so the key stays optional.
    UNIQUE (account_id, idempotency_key)
);

-- One row per (event, endpoint). This table is also the outbox: the API inserts
-- the event and its deliveries in one transaction, and workers pick up due rows.
CREATE TABLE deliveries (
    id               uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    account_id       uuid        NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    event_id         uuid        NOT NULL REFERENCES events (id) ON DELETE CASCADE,
    endpoint_id      uuid        NOT NULL REFERENCES endpoints (id) ON DELETE CASCADE,
    status           text        NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'queued', 'sending', 'delivered', 'dead')),
    attempts         integer     NOT NULL DEFAULT 0,
    -- attempts made before the last manual retry; the limit counts from here.
    retry_base       integer     NOT NULL DEFAULT 0,
    -- pending:          when the next attempt is due.
    -- queued / sending: when the lease runs out and the row may be queued again.
    next_attempt_at  timestamptz NOT NULL DEFAULT now(),
    last_status_code integer,
    last_error       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz,
    UNIQUE (event_id, endpoint_id)
);

-- Partial index: finished rows, which are most of the table, stay out of it.
CREATE INDEX deliveries_due ON deliveries (next_attempt_at)
    WHERE status IN ('pending', 'queued', 'sending');

-- Supports the newest-first list API with keyset pagination.
CREATE INDEX deliveries_account_created ON deliveries (account_id, created_at DESC, id DESC);
