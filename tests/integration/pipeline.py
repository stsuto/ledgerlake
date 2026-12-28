"""Follow the real pipeline from Postgres to silver."""

from __future__ import annotations

import time
import uuid
from typing import Any

from pyiceberg.catalog import Catalog

from lake.applier.assembly import assemble
from lake.applier.bronze_reader import pending_rows
from lake.applier.run_records import latest_cursor
from lake.settings import StackSettings
from lake.tables import LakeNames
from source.connection import APP, RUN, connect
from tests.integration.lakes import published

TIMEOUT_SECONDS = 120.0


def write_sentinel(settings: StackSettings) -> int:
    """Commit one more source transaction and return its id. When it is complete in bronze, so is
    everything that committed before it. The checkpoint of milestone 3a works the same way; this
    row stands in for it, in the same table and as the same role."""
    with connect(settings.source, RUN) as conn:
        conn.execute(
            "INSERT INTO source_checkpoints (id, line_count, totals, balances, created_at) "
            "VALUES (%s, 0, '{}', '{}', now())",
            (uuid.uuid4(),),
        )
        row = conn.execute("SELECT pg_current_xact_id()::text::bigint").fetchone()
    assert row is not None
    return int(row[0])


def wait_until_in_bronze(catalog: Catalog, source_tx_id: int) -> None:
    """Wait for a state that bronze reports, and fail if it never comes. Not a wait for a race to
    pass: the run after it does not depend on how long this took."""
    names = LakeNames()
    cursor = latest_cursor(catalog, names)
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        transactions = assemble(pending_rows(catalog, names, cursor), cursor)
        if any(transaction.source_tx_id == source_tx_id for transaction in transactions):
            return
        time.sleep(0.5)
    raise TimeoutError(f"source transaction {source_tx_id} was not in bronze after {TIMEOUT_SECONDS} s")


def source_rows(settings: StackSettings, table: str) -> list[dict[str, Any]]:
    """A source table with the types silver uses, in the order of its primary key."""
    assert table in {"accounts", "journal_entries", "journal_lines"}
    with connect(settings.source, APP) as conn:
        cursor = conn.execute(f"SELECT * FROM {table}".encode())
        columns = [column.name for column in cursor.description or []]
        rows = [dict(zip(columns, row, strict=True)) for row in cursor]
    for row in rows:
        for name, value in row.items():
            if isinstance(value, uuid.UUID):
                row[name] = str(value)
            elif isinstance(value, dict):
                assert value == {}  # the seeder writes no metadata
                row[name] = "{}"
    return sorted(rows, key=lambda row: row["id"])


def assert_silver_equals_source(settings: StackSettings, catalog: Catalog) -> None:
    """Row for row and column for column, in all three tables."""
    names = LakeNames()
    assert published(catalog, names.silver_accounts) == source_rows(settings, "accounts")
    assert published(catalog, names.silver_entries) == source_rows(settings, "journal_entries")
    assert published(catalog, names.silver_lines) == source_rows(settings, "journal_lines")
