-- Module idempotency: one row per (merchant, Idempotency-Key) (SPEC.md section 3).
--
-- The row serves both execution shapes of section 3.2:
--   * local operations (payout): the row is inserted and completed in ONE transaction, together
--     with the business effect, so nobody ever sees it IN_PROGRESS;
--   * operations that call the processor (milestone 2): the row is committed IN_PROGRESS with a
--     lease in transaction A and completed in transaction B.
--
-- The primary key is the concurrency control: two requests with the same key cannot both insert.
-- The second INSERT ... ON CONFLICT DO NOTHING waits for the first transaction to end and then
-- either inserts (the first rolled back) or does nothing (the first committed). See ADR-0009.

CREATE TABLE idempotency_keys (
    -- Keys are scoped to the merchant: two merchants may use the same key independently.
    -- No foreign key to merchants: this module knows a merchant only as an id (SPEC.md section 1).
    merchant_id           uuid        NOT NULL,
    idempotency_key       text        NOT NULL CHECK (idempotency_key ~ '^[A-Za-z0-9_-]{1,64}$'),
    -- SHA-256 over method, path and canonical body, as lowercase hex.
    fingerprint           text        NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    status                text        NOT NULL CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
    -- Until when the request that inserted the row is presumed to be still working on it.
    lease_expires_at      timestamptz NOT NULL,
    -- The payment operation behind the key, for the processor-call shape. NULL for local operations.
    operation_id          uuid,
    -- The stored response: exactly what the first request was answered with.
    response_status       integer     CHECK (response_status BETWEEN 200 AND 599),
    response_content_type text,
    -- Raw bytes, not jsonb: jsonb would reorder keys and drop whitespace, and a replay must be
    -- byte-identical to the first answer.
    response_body         bytea,
    created_at            timestamptz NOT NULL,
    completed_at          timestamptz,
    PRIMARY KEY (merchant_id, idempotency_key),
    -- A COMPLETED row has a whole response; an IN_PROGRESS row has none of it.
    CONSTRAINT idempotency_keys_response_iff_completed CHECK (
        (status = 'COMPLETED'
            AND response_status IS NOT NULL AND response_content_type IS NOT NULL
            AND response_body IS NOT NULL AND completed_at IS NOT NULL)
        OR
        (status = 'IN_PROGRESS'
            AND response_status IS NULL AND response_content_type IS NULL
            AND response_body IS NULL AND completed_at IS NULL)
    )
);

-- The recovery job of milestone 2 knows an operation, not a key, and must find the key to complete.
-- An operation belongs to at most one key.
CREATE UNIQUE INDEX idempotency_keys_operation_id_idx ON idempotency_keys (operation_id)
    WHERE operation_id IS NOT NULL;

-- The cleanup job deletes COMPLETED rows by age.
CREATE INDEX idempotency_keys_cleanup_idx ON idempotency_keys (created_at)
    WHERE status = 'COMPLETED';

-- Backstop for "a completed key is never rewritten" (SPEC.md section 3.1). The application only
-- ever updates rows WHERE status = 'IN_PROGRESS'; this trigger makes the database refuse anything
-- else, for every role. The identity of a row (merchant, key, fingerprint) never changes either.
CREATE FUNCTION idempotency_reject_rewrite() RETURNS trigger
    LANGUAGE plpgsql AS
$$
BEGIN
    IF OLD.status = 'COMPLETED' THEN
        RAISE EXCEPTION 'idempotency key % of merchant % is COMPLETED and is never rewritten',
            OLD.idempotency_key, OLD.merchant_id
            USING ERRCODE = 'restrict_violation';
    END IF;
    IF NEW.merchant_id <> OLD.merchant_id
        OR NEW.idempotency_key <> OLD.idempotency_key
        OR NEW.fingerprint <> OLD.fingerprint
        OR NEW.created_at <> OLD.created_at THEN
        RAISE EXCEPTION 'merchant, key, fingerprint and creation time of an idempotency key never change'
            USING ERRCODE = 'restrict_violation';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER idempotency_keys_no_rewrite
    BEFORE UPDATE ON idempotency_keys
    FOR EACH ROW EXECUTE FUNCTION idempotency_reject_rewrite();

-- Privileges. V1 gives core_app SELECT and INSERT on every table. This module also needs:
--   UPDATE, only on the columns that change when a key is completed or its lease is taken over;
--   DELETE, to release a key when nothing was done and to clean up old keys.
GRANT UPDATE (status, lease_expires_at, response_status, response_content_type, response_body, completed_at)
    ON idempotency_keys TO core_app;
GRANT DELETE ON idempotency_keys TO core_app;
