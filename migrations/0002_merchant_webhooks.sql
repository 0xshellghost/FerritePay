-- Per-merchant webhook destination and HMAC-SHA256 signing secret
CREATE TABLE merchant_webhooks (
    merchant_id UUID PRIMARY KEY,
    webhook_url TEXT NOT NULL,
    secret      TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Outbox delivery metadata for stale-claim recovery and dead-letter debugging
ALTER TABLE outbox_events
    ADD COLUMN processing_started_at TIMESTAMPTZ,
    ADD COLUMN last_error            TEXT,
    ADD COLUMN delivered_at          TIMESTAMPTZ;

CREATE INDEX idx_outbox_stuck_processing
    ON outbox_events (processing_started_at)
    WHERE status = 'PROCESSING';
