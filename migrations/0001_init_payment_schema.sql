-- Strict domain enums
CREATE TYPE payment_status AS ENUM (
    'CREATED',
    'PENDING',
    'AUTHORIZED',
    'CAPTURED',
    'FAILED',
    'REFUNDED'
);

CREATE TYPE entry_direction AS ENUM ('DEBIT', 'CREDIT');

CREATE TYPE outbox_status AS ENUM ('PENDING', 'PROCESSING', 'DELIVERED', 'DEAD_LETTER');

-- 1. Accounts (required for double-entry bookkeeping)
-- Examples: 'clearing_bank', 'merchant_<id>', 'platform_fees'
CREATE TABLE accounts (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        TEXT NOT NULL UNIQUE,
    currency    CHAR(3) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Payments (core state machine + external bank mapping)
CREATE TABLE payments (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_id         UUID NOT NULL,
    amount              BIGINT NOT NULL CHECK (amount > 0), -- Minor units (paise/cents)
    currency            CHAR(3) NOT NULL,
    status              payment_status NOT NULL DEFAULT 'CREATED',
    external_bank_id    TEXT UNIQUE,                        -- ID returned by fake-bank
    failure_reason      TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Fast lookup for the reconciliation worker finding stuck PENDING payments
CREATE INDEX idx_payments_stuck_pending
    ON payments (created_at)
    WHERE status = 'PENDING';

-- 3. Double-Entry Ledger (immutable, append-only)
-- Every money movement writes >= 2 rows sharing the same transaction_id
-- where SUM(DEBIT) == SUM(CREDIT).
CREATE TABLE ledger_entries (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    transaction_id  UUID NOT NULL,                          -- Groups balanced entries
    payment_id      UUID NOT NULL REFERENCES payments(id),
    account_id      UUID NOT NULL REFERENCES accounts(id),
    direction       entry_direction NOT NULL,
    amount          BIGINT NOT NULL CHECK (amount > 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_ledger_payment_id ON ledger_entries (payment_id);
CREATE INDEX idx_ledger_account_id ON ledger_entries (account_id);

-- 4. Idempotency Keys (prevents duplicate charges on network retries)
CREATE TABLE idempotency_keys (
    idempotency_key TEXT NOT NULL,
    merchant_id     UUID NOT NULL,
    request_hash    TEXT NOT NULL,                          -- SHA-256 of request body
    response_status SMALLINT,                               -- NULL while in-flight
    response_body   JSONB,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at      TIMESTAMPTZ NOT NULL DEFAULT NOW() + INTERVAL '24 hours',
    PRIMARY KEY (merchant_id, idempotency_key)
);

-- 5. Transactional Outbox (reliable webhook delivery)
CREATE TABLE outbox_events (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_id      UUID NOT NULL REFERENCES payments(id),
    event_type      TEXT NOT NULL,                          -- e.g., 'payment.captured'
    payload         JSONB NOT NULL,
    status          outbox_status NOT NULL DEFAULT 'PENDING',
    retry_count     INT NOT NULL DEFAULT 0,
    next_retry_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Partial index so the Tokio webhook worker polls only actionable rows
CREATE INDEX idx_outbox_poll
    ON outbox_events (next_retry_at)
    WHERE status = 'PENDING';