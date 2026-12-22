-- DB-backed revocable API keys, immutable audit logs, and keyset pagination index

CREATE TABLE api_keys (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name         TEXT NOT NULL,
    key_prefix   TEXT NOT NULL,
    key_hash     TEXT NOT NULL UNIQUE,
    merchant_id  UUID,
    revoked_at   TIMESTAMPTZ,
    last_used_at TIMESTAMPTZ,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_api_keys_merchant
    ON api_keys (merchant_id)
    WHERE revoked_at IS NULL;

CREATE TABLE audit_logs (
    id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    actor_key_id TEXT NOT NULL,
    action       TEXT NOT NULL,
    resource_id  UUID,
    metadata     JSONB NOT NULL DEFAULT '{}'::JSONB,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_audit_logs_created_at
    ON audit_logs (created_at DESC, id DESC);

CREATE INDEX idx_payments_merchant_cursor
    ON payments (merchant_id, created_at DESC, id DESC);

CREATE INDEX idx_payments_created_cursor
    ON payments (created_at DESC, id DESC);
