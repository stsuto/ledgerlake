"""C5: the source schema matches the contract, or differs only by new nullable columns.

The check is a SQL file like the others, but it runs in Postgres, inside the checkpoint's
transaction (SPEC.md, "Checkpoints").
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

CHECK = "C5"
CHECK_FILE = Path(__file__).resolve().parent / "checks" / f"{CHECK}.sql"

# What the lake expects of the four captured tables: each column with its type, as
# information_schema.columns names it, and NOT NULL where the source promises a value.
SOURCE_CONTRACT = {
    "accounts": {
        "id": "bigint NOT NULL",
        "code": "text NOT NULL",
        "merchant_id": "uuid",
        "currency": "text NOT NULL",
        "normal_side": "text NOT NULL",
        "allow_negative": "boolean NOT NULL",
        "balance_minor": "bigint NOT NULL",
        "held_minor": "bigint NOT NULL",
        "version": "bigint NOT NULL",
        "created_at": "timestamp with time zone NOT NULL",
    },
    "journal_entries": {
        "id": "uuid NOT NULL",
        "entry_type": "text NOT NULL",
        "business_key": "text NOT NULL",
        "currency": "text NOT NULL",
        "reverses_entry_id": "uuid",
        "metadata": "jsonb NOT NULL",
        "created_at": "timestamp with time zone NOT NULL",
    },
    "journal_lines": {
        "id": "bigint NOT NULL",
        "entry_id": "uuid NOT NULL",
        "line_no": "integer NOT NULL",
        "account_id": "bigint NOT NULL",
        "side": "text NOT NULL",
        "amount_minor": "bigint NOT NULL",
    },
    "source_checkpoints": {
        "id": "uuid NOT NULL",
        "line_count": "bigint NOT NULL",
        "totals": "jsonb NOT NULL",
        "balances": "jsonb NOT NULL",
        "created_at": "timestamp with time zone NOT NULL",
    },
}


def offending_columns(conn: psycopg.Connection) -> list[dict[str, Any]]:
    """The columns that break the contract. Runs in the caller's transaction."""
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(CHECK_FILE.read_bytes(), {"contract": Jsonb(SOURCE_CONTRACT)})
        return cursor.fetchall()
