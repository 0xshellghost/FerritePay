-- Scale balance reads via materialized account counters, enforce double-entry
-- zero-sum invariants inside PostgreSQL, support merchant payouts, and add
-- partial indexes for background retention cleanup.

ALTER TABLE accounts
    ADD COLUMN total_credits BIGINT NOT NULL DEFAULT 0 CHECK (total_credits >= 0),
    ADD COLUMN total_debits  BIGINT NOT NULL DEFAULT 0 CHECK (total_debits >= 0),
    ADD COLUMN balance       BIGINT NOT NULL DEFAULT 0;

UPDATE accounts a
SET
    total_credits = agg.credits,
    total_debits  = agg.debits,
    balance       = agg.credits - agg.debits
FROM (
    SELECT
        account_id,
        COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount ELSE 0 END), 0)::BIGINT AS credits,
        COALESCE(SUM(CASE WHEN direction = 'DEBIT' THEN amount ELSE 0 END), 0)::BIGINT AS debits
    FROM ledger_entries
    GROUP BY account_id
) agg
WHERE a.id = agg.account_id;

CREATE TYPE payout_status AS ENUM ('PAID', 'FAILED');

CREATE TABLE payouts (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    merchant_id UUID NOT NULL,
    amount      BIGINT NOT NULL CHECK (amount > 0),
    currency    CHAR(3) NOT NULL,
    status      payout_status NOT NULL DEFAULT 'PAID',
    destination TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_payouts_merchant_created
    ON payouts (merchant_id, created_at DESC);

ALTER TABLE ledger_entries
    ALTER COLUMN payment_id DROP NOT NULL,
    ADD COLUMN payout_id UUID REFERENCES payouts(id),
    ADD CONSTRAINT chk_ledger_attribution
        CHECK (payment_id IS NOT NULL OR payout_id IS NOT NULL);

CREATE INDEX idx_ledger_transaction_id
    ON ledger_entries (transaction_id);

CREATE INDEX idx_ledger_payout_id
    ON ledger_entries (payout_id)
    WHERE payout_id IS NOT NULL;

CREATE OR REPLACE FUNCTION verify_ledger_transaction_balanced()
RETURNS TRIGGER AS $$
DECLARE
    debit_sum  BIGINT;
    credit_sum BIGINT;
    entry_cnt  BIGINT;
BEGIN
    SELECT
        COALESCE(SUM(CASE WHEN direction = 'DEBIT' THEN amount ELSE 0 END), 0),
        COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount ELSE 0 END), 0),
        COUNT(*)
    INTO debit_sum, credit_sum, entry_cnt
    FROM ledger_entries
    WHERE transaction_id = NEW.transaction_id;

    IF entry_cnt < 2 THEN
        RAISE EXCEPTION 'ledger transaction % must contain at least 2 entries (found %)',
            NEW.transaction_id, entry_cnt;
    END IF;

    IF debit_sum <> credit_sum THEN
        RAISE EXCEPTION 'unbalanced ledger transaction %: debits=% credits=%',
            NEW.transaction_id, debit_sum, credit_sum;
    END IF;

    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

CREATE CONSTRAINT TRIGGER trg_ledger_entries_balanced
    AFTER INSERT ON ledger_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW
    EXECUTE FUNCTION verify_ledger_transaction_balanced();

CREATE OR REPLACE FUNCTION prevent_ledger_entry_mutation()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'ledger_entries is append-only; updates and deletes are forbidden';
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_ledger_entries_immutable
    BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW
    EXECUTE FUNCTION prevent_ledger_entry_mutation();

CREATE INDEX idx_idempotency_keys_expires_at
    ON idempotency_keys (expires_at);

CREATE INDEX idx_outbox_delivered_cleanup
    ON outbox_events (delivered_at)
    WHERE status = 'DELIVERED';
