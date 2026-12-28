"""Direct SQL for the schema tests. Nothing here goes through the seeder, on purpose:
these tests show what the database itself accepts and rejects."""

from __future__ import annotations

import uuid
from collections.abc import Sequence

import psycopg

# (account id, side, amount in minor units)
Line = tuple[int, str, int]


def platform_account(conn: psycopg.Connection, code: str, currency: str = "EUR") -> int:
    row = conn.execute(
        "SELECT id FROM accounts WHERE code = %s AND currency = %s AND merchant_id IS NULL",
        (code, currency),
    ).fetchone()
    assert row is not None
    return int(row[0])


def open_merchant_account(conn: psycopg.Connection, currency: str = "EUR") -> int:
    row = conn.execute(
        "INSERT INTO accounts (code, merchant_id, currency, normal_side, allow_negative, created_at) "
        "VALUES ('MERCHANT_PAYABLE', %s, %s, 'CREDIT', false, now()) RETURNING id",
        (uuid.uuid4(), currency),
    ).fetchone()
    assert row is not None
    return int(row[0])


def insert_entry(
    conn: psycopg.Connection,
    lines: Sequence[Line],
    *,
    currency: str = "EUR",
    business_key: str | None = None,
    reverses_entry_id: uuid.UUID | None = None,
) -> uuid.UUID:
    """Insert one entry and its lines in the caller's transaction. No counters, no commit."""
    entry_id = uuid.uuid4()
    conn.execute(
        "INSERT INTO journal_entries (id, entry_type, business_key, currency, reverses_entry_id, created_at) "
        "VALUES (%s, 'TEST', %s, %s, %s, now())",
        (entry_id, business_key or f"test:{entry_id}", currency, reverses_entry_id),
    )
    add_lines(conn, entry_id, lines)
    return entry_id


def add_lines(
    conn: psycopg.Connection, entry_id: uuid.UUID, lines: Sequence[Line], first_line_no: int = 1
) -> None:
    for line_no, (account_id, side, amount_minor) in enumerate(lines, start=first_line_no):
        conn.execute(
            "INSERT INTO journal_lines (entry_id, line_no, account_id, side, amount_minor) "
            "VALUES (%s, %s, %s, %s, %s)",
            (entry_id, line_no, account_id, side, amount_minor),
        )


def count(conn: psycopg.Connection, table: str) -> int:
    assert table in {"accounts", "journal_entries", "journal_lines", "source_checkpoints"}
    row = conn.execute(f"SELECT count(*) FROM {table}".encode()).fetchone()
    assert row is not None
    return int(row[0])
