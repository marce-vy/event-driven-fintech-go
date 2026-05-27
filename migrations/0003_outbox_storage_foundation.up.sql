CREATE TABLE payment_outbox_events (
    event_id TEXT PRIMARY KEY,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    lifecycle_state TEXT NOT NULL,
    last_attempted_at TIMESTAMPTZ,
    last_outcome_at TIMESTAMPTZ,
    last_outcome_detail TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT payment_outbox_events_lifecycle_state_check
        CHECK (lifecycle_state IN ('pending', 'published', 'failed', 'retryable'))
);

CREATE TABLE wallet_outbox_events (
    event_id TEXT PRIMARY KEY,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    lifecycle_state TEXT NOT NULL,
    last_attempted_at TIMESTAMPTZ,
    last_outcome_at TIMESTAMPTZ,
    last_outcome_detail TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT wallet_outbox_events_lifecycle_state_check
        CHECK (lifecycle_state IN ('pending', 'published', 'failed', 'retryable'))
);

CREATE TABLE gateway_outbox_events (
    event_id TEXT PRIMARY KEY,
    aggregate_type TEXT NOT NULL,
    aggregate_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    lifecycle_state TEXT NOT NULL,
    last_attempted_at TIMESTAMPTZ,
    last_outcome_at TIMESTAMPTZ,
    last_outcome_detail TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT gateway_outbox_events_lifecycle_state_check
        CHECK (lifecycle_state IN ('pending', 'published', 'failed', 'retryable'))
);

CREATE INDEX idx_payment_outbox_events_state_created_at
    ON payment_outbox_events (lifecycle_state, created_at);

CREATE INDEX idx_payment_outbox_events_aggregate
    ON payment_outbox_events (aggregate_type, aggregate_id);

CREATE INDEX idx_wallet_outbox_events_state_created_at
    ON wallet_outbox_events (lifecycle_state, created_at);

CREATE INDEX idx_wallet_outbox_events_aggregate
    ON wallet_outbox_events (aggregate_type, aggregate_id);

CREATE INDEX idx_gateway_outbox_events_state_created_at
    ON gateway_outbox_events (lifecycle_state, created_at);

CREATE INDEX idx_gateway_outbox_events_aggregate
    ON gateway_outbox_events (aggregate_type, aggregate_id);
