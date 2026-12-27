-- Module merchants: merchants, their API keys (hashed) and fee configuration.
--
-- Privileges: nothing is granted here on purpose. The default from V1 gives core_app SELECT and
-- INSERT, and that is all this module needs: a merchant, a key and a fee row are created once and
-- read afterwards. The application never changes or deletes them, so it has no UPDATE or DELETE.

CREATE TABLE merchants (
    id         uuid        PRIMARY KEY,
    -- Stable, human-chosen handle. It is what makes registering a merchant idempotent
    -- (INSERT ... ON CONFLICT (code) DO NOTHING).
    code       text        NOT NULL UNIQUE CHECK (code ~ '^[a-z0-9][a-z0-9-]{0,62}[a-z0-9]$'),
    name       text        NOT NULL CHECK (length(name) BETWEEN 1 AND 200),
    created_at timestamptz NOT NULL
);

-- One row per API key. Only the SHA-256 of the key is stored (ADR-0003): the key itself exists
-- only on the merchant's side and in the request header.
CREATE TABLE merchant_api_keys (
    key_hash    text        PRIMARY KEY CHECK (key_hash ~ '^[0-9a-f]{64}$'),
    merchant_id uuid        NOT NULL REFERENCES merchants (id),
    created_at  timestamptz NOT NULL
);

CREATE INDEX merchant_api_keys_merchant_id_idx ON merchant_api_keys (merchant_id);

-- Fee = round_half_even(amount * fee_bps / 10000) + fee_fixed_minor, capped at the amount.
-- Per (merchant, currency), because a fixed fee in cents is not a fixed fee in yen.
CREATE TABLE merchant_fee_configs (
    merchant_id     uuid    NOT NULL REFERENCES merchants (id),
    currency        text    NOT NULL CHECK (currency IN ('EUR', 'USD', 'JPY')),
    fee_bps         integer NOT NULL CHECK (fee_bps BETWEEN 0 AND 10000),
    fee_fixed_minor bigint  NOT NULL CHECK (fee_fixed_minor >= 0),
    PRIMARY KEY (merchant_id, currency)
);
