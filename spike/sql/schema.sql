-- Spike copy of the source schema. Adapted from docs/review/recon-schema/V3__ledger.sql
-- (payment-ledger-recon at e9be5fc). Differences, as listed in SPEC.md and ADR-0002:
-- role names, the platform accounts in their own file, source_checkpoints, REPLICA IDENTITY
-- FULL, and the grants for ledger_run and ledger_cdc. Runs as ledger_owner.
--
-- Module ledger: accounts, journal entries, journal lines (SPEC.md section 2).
--
-- The application checks the invariants first, in LedgerService. Everything in this file that
-- rejects something is the backstop: it must hold even for SQL that bypasses the service.
--
--   L1  balanced entries          deferred constraint triggers, checked at COMMIT
--   L2  append-only journal       triggers on UPDATE, DELETE, TRUNCATE (for every role, owner
--                                 included) and no UPDATE/DELETE/TRUNCATE grant for ledger_app
--   L4  no negative payable       CHECK constraints on accounts
--   L5  one entry per key         UNIQUE (business_key)
--   L7  positive line amounts     CHECK (amount_minor > 0)

-- ---------------------------------------------------------------------------------------------
-- accounts
-- ---------------------------------------------------------------------------------------------

CREATE TABLE accounts (
    -- Ascending numeric id on purpose: posting locks account rows in ascending id order.
    id             bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    code           text        NOT NULL
                   CHECK (code IN ('PROCESSOR_RECEIVABLE', 'BANK_CASH', 'FEE_REVENUE', 'SUSPENSE', 'MERCHANT_PAYABLE')),
    -- The owner. NULL for the platform's own accounts. No foreign key to merchants: the ledger
    -- module does not know the merchants module, a merchant is an opaque id here.
    merchant_id    uuid,
    currency       text        NOT NULL CHECK (currency IN ('EUR', 'USD', 'JPY')),
    -- The side on which this account's balance is expressed.
    normal_side    text        NOT NULL CHECK (normal_side IN ('DEBIT', 'CREDIT')),
    allow_negative boolean     NOT NULL,
    -- Cached balance on the normal side: sum of normal-side lines minus sum of opposite-side lines (L3).
    balance_minor  bigint      NOT NULL DEFAULT 0,
    -- Amount reserved by refunds in flight. Only MERCHANT_PAYABLE accounts ever carry a hold.
    held_minor     bigint      NOT NULL DEFAULT 0,
    -- Counts the changes applied to this row: one per posted entry that touches the account and
    -- one per hold placed or released. Not used for concurrency control (ADR-0005).
    version        bigint      NOT NULL DEFAULT 0,
    created_at     timestamptz NOT NULL,

    -- One account per (code, owner, currency). NULLS NOT DISTINCT makes the platform's NULL owner
    -- count as equal to itself, so there is exactly one BANK_CASH account per currency.
    CONSTRAINT accounts_code_owner_currency_key UNIQUE NULLS NOT DISTINCT (code, merchant_id, currency),

    CONSTRAINT accounts_owner_matches_code CHECK ((code = 'MERCHANT_PAYABLE') = (merchant_id IS NOT NULL)),
    CONSTRAINT accounts_only_payable_cannot_go_negative CHECK ((code = 'MERCHANT_PAYABLE') = (NOT allow_negative)),
    CONSTRAINT accounts_holds_only_on_payable CHECK (held_minor = 0 OR code = 'MERCHANT_PAYABLE'),

    -- L4, the backstop. The service checks this under a row lock before it writes; if a bug or a
    -- race ever got past that check, the transaction fails here instead of committing.
    CONSTRAINT accounts_held_not_negative CHECK (held_minor >= 0),
    CONSTRAINT accounts_available_not_negative CHECK (allow_negative OR balance_minor - held_minor >= 0)
);

-- The application may change the three counters of an account and nothing else about it.
GRANT UPDATE (balance_minor, held_minor, version) ON accounts TO ledger_app;

-- ---------------------------------------------------------------------------------------------
-- journal
-- ---------------------------------------------------------------------------------------------

CREATE TABLE journal_entries (
    id                uuid        PRIMARY KEY,
    entry_type        text        NOT NULL CHECK (entry_type ~ '^[A-Z][A-Z0-9_]{0,39}$'),
    -- Identifies the business event, for example 'capture:<operationId>'. The unique constraint
    -- is what makes posting idempotent (L5): INSERT ... ON CONFLICT (business_key) DO NOTHING.
    business_key      text        NOT NULL CHECK (length(business_key) BETWEEN 1 AND 200),
    currency          text        NOT NULL CHECK (currency IN ('EUR', 'USD', 'JPY')),
    -- Set on a reversal. Unique: an entry is reversed at most once.
    reverses_entry_id uuid        REFERENCES journal_entries (id),
    metadata          jsonb       NOT NULL DEFAULT '{}'::jsonb,
    created_at        timestamptz NOT NULL,

    CONSTRAINT journal_entries_business_key_key UNIQUE (business_key),
    CONSTRAINT journal_entries_reverses_entry_id_key UNIQUE (reverses_entry_id)
);

-- Newest-first listing with keyset pagination.
CREATE INDEX journal_entries_created_at_id_idx ON journal_entries (created_at, id);

CREATE TABLE journal_lines (
    id           bigint  GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    entry_id     uuid    NOT NULL REFERENCES journal_entries (id),
    line_no      integer NOT NULL CHECK (line_no >= 1),
    account_id   bigint  NOT NULL REFERENCES accounts (id),
    side         text    NOT NULL CHECK (side IN ('DEBIT', 'CREDIT')),
    -- L7.
    amount_minor bigint  NOT NULL CHECK (amount_minor > 0),

    CONSTRAINT journal_lines_entry_line_key UNIQUE (entry_id, line_no)
);

-- Recomputing an account's balance from its lines, and listing an account's entries.
CREATE INDEX journal_lines_account_id_idx ON journal_lines (account_id);

-- ---------------------------------------------------------------------------------------------
-- L2: the journal is append-only, for every role
-- ---------------------------------------------------------------------------------------------
-- ledger_app has no UPDATE, DELETE or TRUNCATE privilege on these tables (ADR-0002: a new table is
-- SELECT and INSERT only). The triggers cover the roles that do have the privilege, the owner
-- included. A correction is a new reversing entry, never a change to an old one.

CREATE FUNCTION ledger_reject_journal_change() RETURNS trigger
    LANGUAGE plpgsql AS
$$
BEGIN
    RAISE EXCEPTION 'L2: table % is append-only, % is not allowed; post a reversing entry instead',
        TG_TABLE_NAME, TG_OP
        USING ERRCODE = 'restrict_violation';
END;
$$;

CREATE TRIGGER journal_entries_no_update_or_delete
    BEFORE UPDATE OR DELETE ON journal_entries
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_journal_change();

CREATE TRIGGER journal_entries_no_truncate
    BEFORE TRUNCATE ON journal_entries
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_journal_change();

CREATE TRIGGER journal_lines_no_update_or_delete
    BEFORE UPDATE OR DELETE ON journal_lines
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_journal_change();

CREATE TRIGGER journal_lines_no_truncate
    BEFORE TRUNCATE ON journal_lines
    FOR EACH STATEMENT EXECUTE FUNCTION ledger_reject_journal_change();

-- ---------------------------------------------------------------------------------------------
-- L1: every entry is balanced, checked at COMMIT
-- ---------------------------------------------------------------------------------------------
-- An entry is written as one header row and then its lines, so it is necessarily unbalanced for
-- a moment inside the transaction. The check is therefore deferred to COMMIT. It fires once for
-- the header (which catches an entry without lines) and once for every line (which catches lines
-- added to an entry by any later transaction), and each time it looks at the whole entry.

CREATE FUNCTION ledger_check_entry_is_balanced() RETURNS trigger
    LANGUAGE plpgsql AS
$$
DECLARE
    checked_entry_id uuid;
    line_count       bigint;
    debit_total      numeric;
    credit_total     numeric;
    foreign_lines    bigint;
BEGIN
    IF TG_TABLE_NAME = 'journal_entries' THEN
        checked_entry_id := NEW.id;
    ELSE
        checked_entry_id := NEW.entry_id;
    END IF;

    SELECT count(l.id),
           coalesce(sum(l.amount_minor) FILTER (WHERE l.side = 'DEBIT'), 0),
           coalesce(sum(l.amount_minor) FILTER (WHERE l.side = 'CREDIT'), 0),
           count(l.id) FILTER (WHERE a.currency <> e.currency)
      INTO line_count, debit_total, credit_total, foreign_lines
      FROM journal_entries e
      LEFT JOIN journal_lines l ON l.entry_id = e.id
      LEFT JOIN accounts a ON a.id = l.account_id
     WHERE e.id = checked_entry_id;

    IF line_count < 2 THEN
        RAISE EXCEPTION 'L1: journal entry % has % line(s), at least two are required', checked_entry_id, line_count
            USING ERRCODE = 'check_violation';
    END IF;
    IF debit_total <> credit_total THEN
        RAISE EXCEPTION 'L1: journal entry % is not balanced: debits % and credits %',
            checked_entry_id, debit_total, credit_total
            USING ERRCODE = 'check_violation';
    END IF;
    IF foreign_lines > 0 THEN
        RAISE EXCEPTION 'L1: journal entry % has % line(s) on an account in another currency',
            checked_entry_id, foreign_lines
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NULL;
END;
$$;

CREATE CONSTRAINT TRIGGER journal_entries_balanced_at_commit
    AFTER INSERT ON journal_entries
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_check_entry_is_balanced();

CREATE CONSTRAINT TRIGGER journal_lines_balanced_at_commit
    AFTER INSERT ON journal_lines
    DEFERRABLE INITIALLY DEFERRED
    FOR EACH ROW EXECUTE FUNCTION ledger_check_entry_is_balanced();

-- ---------------------------------------------------------------------------------------------
-- Ledgerlake's additions
-- ---------------------------------------------------------------------------------------------

-- One row per run: the numbers the run read while it held the checkpoint's locks.
CREATE TABLE source_checkpoints (
    id         uuid        PRIMARY KEY,
    line_count bigint      NOT NULL,
    totals     jsonb       NOT NULL,
    balances   jsonb       NOT NULL,
    created_at timestamptz NOT NULL
);

-- Full row images in the WAL, so the `before` image of an update is complete.
ALTER TABLE accounts           REPLICA IDENTITY FULL;
ALTER TABLE journal_entries    REPLICA IDENTITY FULL;
ALTER TABLE journal_lines      REPLICA IDENTITY FULL;
ALTER TABLE source_checkpoints REPLICA IDENTITY FULL;

GRANT SELECT, INSERT ON accounts, journal_entries, journal_lines TO ledger_app;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO ledger_app;

-- The run reads the source, takes the checkpoint's SHARE locks (MAINTAIN is what allows
-- LOCK TABLE without UPDATE, DELETE or TRUNCATE) and inserts the checkpoint row.
GRANT SELECT ON accounts, journal_entries, journal_lines, source_checkpoints TO ledger_run;
GRANT MAINTAIN ON accounts, journal_entries, journal_lines TO ledger_run;
GRANT INSERT ON source_checkpoints TO ledger_run;

-- Debezium reads table definitions through this role.
GRANT SELECT ON accounts, journal_entries, journal_lines, source_checkpoints TO ledger_cdc;

-- Debezium is told never to create a publication (publication.autocreate.mode=disabled).
CREATE PUBLICATION ledgerlake FOR TABLE accounts, journal_entries, journal_lines, source_checkpoints;
