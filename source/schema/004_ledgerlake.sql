-- Step 4 of 5. Runs as ledger_owner.
--
-- What Ledgerlake adds to the ledger tables (ADR-0002): the checkpoint table, full row images
-- for change capture, and the grants of the three roles that are not the owner.

-- One row per run: the numbers the run read while it held the checkpoint's locks
-- (SPEC.md, "Checkpoints").
CREATE TABLE source_checkpoints (
    id         uuid        PRIMARY KEY,
    line_count bigint      NOT NULL,
    totals     jsonb       NOT NULL,
    balances   jsonb       NOT NULL,
    created_at timestamptz NOT NULL
);

-- Full row images in the WAL, so that the `before` image of an update is complete. Without
-- this, an account update would carry only the primary key as its `before` image, and the
-- lake could not check which columns changed (C4) or by how much (I7).
ALTER TABLE accounts           REPLICA IDENTITY FULL;
ALTER TABLE journal_entries    REPLICA IDENTITY FULL;
ALTER TABLE journal_lines      REPLICA IDENTITY FULL;
ALTER TABLE source_checkpoints REPLICA IDENTITY FULL;

-- ledger_app, the seeder: read and insert. Its only UPDATE is on the three counters of
-- accounts, granted in 003_ledger.sql. It has no DELETE and no TRUNCATE anywhere.
-- The id columns of accounts and journal_lines are identity columns; an insert needs no
-- privilege on their sequences.
GRANT SELECT, INSERT ON accounts, journal_entries, journal_lines TO ledger_app;

-- ledger_run, `ledgerlake run`: reads the source and writes the checkpoint.
--   SELECT on every captured table: the schema check reads information_schema.columns, which
--     shows only columns the current role has a privilege on. A missing grant would look like
--     a missing column.
--   MAINTAIN on the three ledger tables: allows LOCK TABLE ... IN SHARE MODE without granting
--     UPDATE, DELETE or TRUNCATE. This is why Postgres 17 or later is required.
--   INSERT on source_checkpoints: the checkpoint row.
GRANT SELECT ON accounts, journal_entries, journal_lines, source_checkpoints TO ledger_run;
GRANT MAINTAIN ON accounts, journal_entries, journal_lines TO ledger_run;
GRANT INSERT ON source_checkpoints TO ledger_run;

-- ledger_cdc, Debezium: reads the table definitions.
GRANT SELECT ON accounts, journal_entries, journal_lines, source_checkpoints TO ledger_cdc;
