"""The four roles may do what SPEC.md, "Source contract", says, and nothing more."""

from __future__ import annotations

import uuid

import pytest
from psycopg import errors

from source.connection import APP, CDC, RUN, SourceSettings, connect
from tests.source.sql_helpers import platform_account

CHECKPOINT_LOCK = "LOCK TABLE journal_entries, journal_lines, accounts IN SHARE MODE"
INSERT_CHECKPOINT = (
    "INSERT INTO source_checkpoints (id, line_count, totals, balances, created_at) "
    "VALUES (%s, 0, '{}', '{}', now())"
)


def test_the_seeder_may_update_the_three_counters_of_an_account(source: SourceSettings) -> None:
    with connect(source, APP) as conn:
        cash = platform_account(conn, "BANK_CASH")
        conn.execute(
            "UPDATE accounts SET balance_minor = 5, held_minor = 0, version = 1 WHERE id = %s", (cash,)
        )


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE accounts SET code = 'SUSPENSE'",
        "UPDATE accounts SET currency = 'USD'",
        "UPDATE accounts SET allow_negative = true",
        "UPDATE accounts SET normal_side = 'DEBIT'",
        "UPDATE accounts SET merchant_id = NULL",
        "UPDATE accounts SET created_at = now()",
        "DELETE FROM accounts",
        "TRUNCATE accounts CASCADE",
        "CREATE TABLE scratch (id int)",
        "SELECT * FROM source_checkpoints",
        CHECKPOINT_LOCK,
    ],
)
def test_the_seeder_may_do_nothing_else(source: SourceSettings, statement: str) -> None:
    with connect(source, APP) as conn, pytest.raises(errors.InsufficientPrivilege):
        conn.execute(statement.encode())


def test_the_run_can_take_the_checkpoint_locks_and_write_a_checkpoint(source: SourceSettings) -> None:
    with connect(source, RUN) as conn:
        conn.execute(CHECKPOINT_LOCK)
        assert conn.execute("SELECT count(*) FROM accounts").fetchone() == (12,)
        conn.execute(INSERT_CHECKPOINT, (uuid.uuid4(),))
    with connect(source, RUN) as conn:
        assert conn.execute("SELECT count(*) FROM source_checkpoints").fetchone() == (1,)


def test_the_run_sees_every_column_of_every_captured_table(source: SourceSettings) -> None:
    # information_schema.columns shows only columns the role has a privilege on. The schema
    # check (C5) reads it as this role, so a missing grant would look like a missing column.
    with connect(source, RUN) as conn:
        rows = conn.execute(
            "SELECT table_name, count(*) FROM information_schema.columns "
            "WHERE table_schema = 'public' GROUP BY table_name ORDER BY table_name"
        ).fetchall()
    assert rows == [("accounts", 10), ("journal_entries", 7), ("journal_lines", 6), ("source_checkpoints", 5)]


@pytest.mark.parametrize(
    "statement",
    [
        "INSERT INTO accounts (code, currency, normal_side, allow_negative, created_at) "
        "VALUES ('SUSPENSE', 'EUR', 'CREDIT', true, now())",
        "INSERT INTO journal_entries (id, entry_type, business_key, currency, created_at) "
        "VALUES (gen_random_uuid(), 'TEST', 'k', 'EUR', now())",
        "UPDATE accounts SET balance_minor = 1",
        "DELETE FROM source_checkpoints",
        "UPDATE source_checkpoints SET line_count = 1",
        "TRUNCATE journal_lines",
    ],
)
def test_the_run_cannot_write_to_the_ledger(source: SourceSettings, statement: str) -> None:
    with connect(source, RUN) as conn, pytest.raises(errors.InsufficientPrivilege):
        conn.execute(statement.encode())


def test_debeziums_role_can_read_the_captured_tables_and_write_nothing(source: SourceSettings) -> None:
    with connect(source, CDC) as conn:
        for table in ("accounts", "journal_entries", "journal_lines", "source_checkpoints"):
            conn.execute(f"SELECT count(*) FROM {table}".encode())
        with pytest.raises(errors.InsufficientPrivilege):
            conn.execute(INSERT_CHECKPOINT, (uuid.uuid4(),))
