-- Track cumulative partial captures, partial refunds, and authorization expiry
ALTER TABLE payments
    ADD COLUMN captured_amount BIGINT NOT NULL DEFAULT 0 CHECK (captured_amount >= 0),
    ADD COLUMN refunded_amount BIGINT NOT NULL DEFAULT 0 CHECK (refunded_amount >= 0 AND refunded_amount <= captured_amount),
    ADD COLUMN expires_at      TIMESTAMPTZ NOT NULL DEFAULT NOW() + INTERVAL '7 days',
    ADD CONSTRAINT chk_payments_captured_lte_amount CHECK (captured_amount <= amount);

-- Backfill existing CAPTURED/REFUNDED rows created prior to partial tracking
UPDATE payments
SET captured_amount = amount
WHERE status IN ('CAPTURED', 'REFUNDED') AND captured_amount = 0;

UPDATE payments
SET refunded_amount = amount
WHERE status = 'REFUNDED' AND refunded_amount = 0;

-- Individual partial capture audit log
CREATE TABLE captures (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_id       UUID NOT NULL REFERENCES payments(id),
    amount           BIGINT NOT NULL CHECK (amount > 0),
    external_bank_id TEXT,
    status           TEXT NOT NULL CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED')),
    failure_reason   TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_captures_payment_id ON captures (payment_id);

-- Individual partial refund audit log
CREATE TABLE refunds (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    payment_id       UUID NOT NULL REFERENCES payments(id),
    amount           BIGINT NOT NULL CHECK (amount > 0),
    external_bank_id TEXT,
    status           TEXT NOT NULL CHECK (status IN ('PENDING', 'SUCCEEDED', 'FAILED')),
    failure_reason   TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_refunds_payment_id ON refunds (payment_id);

-- Fast lookup for reconciliation worker across PENDING, CAPTURING, REFUNDING, and expired AUTHORIZED holds
CREATE INDEX idx_payments_in_progress
    ON payments (updated_at)
    WHERE status IN ('PENDING', 'CAPTURING', 'REFUNDING');

CREATE INDEX idx_payments_authorized_expiry
    ON payments (expires_at)
    WHERE status = 'AUTHORIZED' AND captured_amount = 0;
