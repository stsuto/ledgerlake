-- Module payments, first table: payouts (SPEC.md section 4.1).
--
-- A payout is a local operation: no processor is involved. The row is inserted in the same
-- transaction as its idempotency key and its journal entry (business key 'payout:<id>'), so a
-- payout row exists exactly when its entry exists.
--
-- Privileges: nothing is granted here on purpose. The default from V1 gives core_app SELECT and
-- INSERT. A payout is never changed or deleted; a wrong one is corrected by a reversing entry.

CREATE TABLE payouts (
    id           uuid        PRIMARY KEY,
    merchant_id  uuid        NOT NULL REFERENCES merchants (id),
    -- Minor units of the currency; the API allows 1 to 999,999,999,999.
    amount_minor bigint      NOT NULL CHECK (amount_minor BETWEEN 1 AND 999999999999),
    currency     text        NOT NULL CHECK (currency IN ('EUR', 'USD', 'JPY')),
    created_at   timestamptz NOT NULL
);

CREATE INDEX payouts_merchant_id_created_at_idx ON payouts (merchant_id, created_at);
