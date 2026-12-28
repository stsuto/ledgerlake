"""The source database of a test that feeds its lake from the recording.

A run writes its checkpoint to Postgres and waits until change capture has delivered it. A lake of
a test's own has no change capture. So this module plays both parts: it writes to a real Postgres
what the recorded source transactions had committed, and it puts the checkpoint into the test's
bronze as Debezium and the bronze writer would.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from typing import Any

import psycopg
from pyiceberg.catalog import Catalog

from lake.applier.checkpoint import Checkpoint, take_checkpoint
from lake.bronze.envelope import MARKER_TABLE, to_row
from lake.tables import LakeNames
from lake.topics import PREFIX, TRANSACTION_TOPIC
from source.connection import SourceSettings, connect
from source.schema.setup import apply_schema
from tests.fixtures.recording import NOW
from tests.integration.lakes import fill_bronze
from tests.support import SUPERUSER, SourceDatabases

Rows = list[dict[str, Any]]

# When the test's Postgres "committed" a checkpoint. After every recorded transaction.
COMMITTED_AT = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)

# The transaction ids of the test's Postgres start as low as the recorded ones, and the two would
# collide. Far above both, a checkpoint can only be found where the test delivered it.
TX_ID_OFFSET = 1_000_000

# OVERRIDING SYSTEM VALUE: the ids are identity columns, and the recorded ones must be kept.
WRITE = {
    "accounts": """
        INSERT INTO accounts OVERRIDING SYSTEM VALUE
        SELECT * FROM jsonb_populate_record(NULL::accounts, %s)
            ON CONFLICT (id) DO UPDATE SET balance_minor = excluded.balance_minor,
                                           held_minor = excluded.held_minor,
                                           version = excluded.version
    """,
    "journal_entries": """
        INSERT INTO journal_entries
        SELECT * FROM jsonb_populate_record(NULL::journal_entries, %s)
            ON CONFLICT (id) DO NOTHING
    """,
    "journal_lines": """
        INSERT INTO journal_lines OVERRIDING SYSTEM VALUE
        SELECT * FROM jsonb_populate_record(NULL::journal_lines, %s)
            ON CONFLICT (id) DO NOTHING
    """,
}


@dataclass(frozen=True)
class RecordedSource:
    catalog: Catalog
    names: LakeNames
    settings: SourceSettings

    def commit(self, rows: Rows) -> None:
        """Write to Postgres every source transaction that has its END marker in `rows`, in commit
        order. Rows that Postgres has already are left alone, so a test can call this again with
        more. Not with `assemble`: that is part of what is tested."""
        ends = sorted({(row["lsn"], row["source_tx_id"]) for row in rows if row["op"] == "END"})
        with connect(self.settings, SUPERUSER) as conn:
            # The recorded rows are written as they are: no trigger judges them a second time.
            conn.execute("SET LOCAL session_replication_role = replica")
            for _, source_tx_id in ends:
                changes = [
                    row
                    for row in rows
                    if row["source_tx_id"] == source_tx_id and row["source_table"] != MARKER_TABLE
                ]
                for row in sorted(changes, key=lambda row: row["lsn"]):
                    conn.execute(WRITE[row["source_table"]].encode(), (row["after"],))

    def take_checkpoint_without_capture(self, conn: psycopg.Connection) -> Checkpoint:
        """The real checkpoint, which never arrives in bronze."""
        checkpoint = take_checkpoint(conn)
        return replace(checkpoint, source_tx_id=checkpoint.source_tx_id + TX_ID_OFFSET)

    def take_checkpoint(self, conn: psycopg.Connection) -> Checkpoint:
        """The real checkpoint, and then its two messages in bronze. Tests put this in the place of
        `take_checkpoint` in lake/applier/run.py."""
        checkpoint = self.take_checkpoint_without_capture(conn)
        self._deliver(conn, checkpoint)
        return checkpoint

    def _deliver(self, conn: psycopg.Connection, checkpoint: Checkpoint) -> None:
        fields = ("op", "lsn")
        bronze = self.catalog.load_table(self.names.bronze_events)
        rows = bronze.scan(selected_fields=fields).to_arrow().to_pylist()
        # Just past the last commit that bronze knows, and before whatever the test adds later.
        last = max((row["lsn"] for row in rows if row["op"] == "END"), default=0)
        captured = conn.execute(
            "SELECT id::text, line_count, totals::text, balances::text, created_at::text "
            "FROM source_checkpoints WHERE id = %s",
            (checkpoint.id,),
        ).fetchone()
        assert captured is not None
        image = dict(zip(("id", "line_count", "totals", "balances", "created_at"), captured, strict=True))

        table, tx_id = "source_checkpoints", checkpoint.source_tx_id
        ts_ms = int(COMMITTED_AT.timestamp() * 1000)
        change = {
            "op": "c",
            "source": {"table": table, "lsn": last + 1, "txId": tx_id, "ts_ms": ts_ms},
            "before": None,
            "after": image,
        }
        marker_id = f"{tx_id}:{last + 2}"
        end = {
            "status": "END",
            "id": marker_id,
            "event_count": 1,
            "data_collections": [{"data_collection": f"public.{table}", "event_count": 1}],
            "ts_ms": ts_ms,
        }
        fill_bronze(
            self.catalog,
            self.names,
            [
                _bronze_row(f"{PREFIX}.public.{table}", tx_id, {"id": checkpoint.id}, change),
                _bronze_row(TRANSACTION_TOPIC, tx_id, {"id": marker_id}, end),
            ],
        )


def _bronze_row(topic: str, offset: int, key: dict[str, Any], value: dict[str, Any]) -> dict[str, Any]:
    return to_row(
        topic=topic,
        partition=0,
        offset=offset,  # any number that no other message of the topic has
        key=json.dumps(key).encode(),
        value=json.dumps(value).encode(),
        batch_id="checkpoint",
        ingested_at=NOW,
    )


def new_recorded_source(catalog: Catalog, names: LakeNames, databases: SourceDatabases) -> RecordedSource:
    """An empty source with the schema. Without the platform accounts: they are in the recording."""
    settings = databases.new_empty()
    apply_schema(settings)
    return RecordedSource(catalog, names, settings)
