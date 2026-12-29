"""The checkpoint: one exact point in the source at which a run compares silver with Postgres.

The source moves and the lake lags behind it. The run therefore writes a row into the source
and reads the ledger's numbers in the same transaction. Change capture delivers that row like any
other, so its place in commit order says exactly which source transactions the numbers include.
"""

from __future__ import annotations

import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, NamedTuple

import psycopg
from psycopg.types.json import Jsonb
from pyiceberg.catalog import Catalog

from lake.applier.assembly import SourceTransaction, assemble
from lake.applier.bronze_reader import end_marker, pending_rows
from lake.audit.source_schema import offending_columns
from lake.tables import LakeNames

TIMEOUT_SECONDS = 120  # the default of `ledgerlake run --checkpoint-timeout`
POLL_SECONDS = 0.5


class Totals(NamedTuple):
    debits: int
    credits: int


@dataclass(frozen=True)
class Checkpoint:
    """What the run read in the checkpoint's transaction. The checks use these numbers and never
    the captured row: that row has come through the pipeline the checks are there to judge."""

    id: str
    source_tx_id: int
    line_count: int
    totals: dict[str, Totals]  # by currency
    balances: dict[int, int]  # balance_minor by account id


class SchemaMismatch(Exception):
    """The source schema breaks the contract (C5). No checkpoint was written."""

    def __init__(self, offending: list[dict[str, Any]]) -> None:
        columns = ", ".join(f"{row['table_name']}.{row['column_name']}" for row in offending)
        super().__init__(f"the source schema does not match the contract: {columns}")
        self.offending = offending


class CheckpointNotCaptured(Exception):
    """The checkpoint, or a source transaction before it, is not complete in bronze in time."""


class LedgerBusy(Exception):
    """The ledger tables could not be locked in time. No checkpoint was written."""


@dataclass(frozen=True)
class CapturedCheckpoint:
    # Everything the run has to apply, in commit order. The checkpoint's own is the last.
    transactions: list[SourceTransaction]
    committed_at: datetime  # when Postgres committed the checkpoint


def limit_lock_wait(conn: psycopg.Connection, timeout_seconds: int) -> None:
    """Let no statement on `conn` wait longer than this for a table lock.

    While the checkpoint waits for one open writer, every new writer queues up behind it. Without
    a limit, one forgotten session and one run would together stop the source for good.
    """
    # At least one second: to Postgres, 0 means no limit.
    conn.execute("SELECT set_config('lock_timeout', %s, false)", (f"{max(timeout_seconds, 1)}s",))


def take_checkpoint(conn: psycopg.Connection) -> Checkpoint:
    """Write a checkpoint in one transaction. `conn` is in autocommit mode, as `ledger_run`."""
    try:
        return _take_checkpoint(conn)
    except psycopg.errors.UndefinedTable as error:
        # A ledger table is gone, so the lock failed before C5 could say so. Ask it now.
        offending = offending_columns(conn)
        if not offending:
            raise
        raise SchemaMismatch(offending) from error


def _take_checkpoint(conn: psycopg.Connection) -> Checkpoint:
    with conn.transaction():
        # First, before anything is read. The locks wait for every writer that has begun to write
        # and hold back the others, so each source transaction is wholly before or wholly after
        # the checkpoint in commit order. Without them, one could be in some of the numbers below
        # and not in others. The order of the tables is the order in which every writer touches
        # them; in another order, a writer and the checkpoint could wait for each other for ever.
        conn.execute("LOCK TABLE journal_entries, journal_lines, accounts IN SHARE MODE")

        # Under the locks, so that no ledger table can change between this check and the reads.
        if offending := offending_columns(conn):
            raise SchemaMismatch(offending)  # leaves the block, which rolls back

        checkpoint = _read_ledger(conn)
        conn.execute(
            "INSERT INTO source_checkpoints (id, line_count, totals, balances, created_at) "
            "VALUES (%s, %s, %s, %s, now())",
            (
                checkpoint.id,
                checkpoint.line_count,
                Jsonb({currency: total._asdict() for currency, total in checkpoint.totals.items()}),
                Jsonb(checkpoint.balances),
            ),
        )
    return checkpoint


def _read_ledger(conn: psycopg.Connection) -> Checkpoint:
    # ::xid cuts the id to its low 32 bits, which is all that change capture sends. Without it, no
    # run would find its checkpoint after the source has counted past 2^32 (ADR-0009).
    row = conn.execute(
        "SELECT pg_current_xact_id()::xid::text::bigint, (SELECT count(*) FROM journal_lines)"
    ).fetchone()
    assert row is not None
    # sum() of a bigint is a numeric, which psycopg returns as a Decimal. int() of it is exact.
    totals = conn.execute(
        """
        SELECT e.currency,
               coalesce(sum(l.amount_minor) FILTER (WHERE l.side = 'DEBIT'), 0),
               coalesce(sum(l.amount_minor) FILTER (WHERE l.side = 'CREDIT'), 0)
          FROM journal_lines l
          JOIN journal_entries e ON e.id = l.entry_id
         GROUP BY e.currency
        """
    ).fetchall()
    balances = conn.execute("SELECT id, balance_minor FROM accounts").fetchall()
    return Checkpoint(
        id=str(uuid.uuid4()),
        source_tx_id=row[0],
        line_count=row[1],
        totals={currency: Totals(int(debits), int(credits_)) for currency, debits, credits_ in totals},
        balances=dict(balances),
    )


def entries_with_lines(
    conn: psycopg.Connection, transactions: Sequence[SourceTransaction]
) -> dict[str, str | None]:
    """For the incident report of a run that C4 blocked. Of the entries that `transactions` change or
    delete, those that still have lines in the source, with their currency there: None if the entry
    itself is gone.

    Asked in Postgres. The lake cannot tell: some of the lines can be in quarantine, or never have
    arrived.
    """
    changed = {
        str(event.before.get("id"))
        for transaction in transactions
        for event in transaction.events
        if event.source_table == "journal_entries" and event.before is not None
    }
    rows = conn.execute(
        "SELECT DISTINCT l.entry_id::text, e.currency FROM journal_lines l "
        "LEFT JOIN journal_entries e ON e.id = l.entry_id WHERE l.entry_id::text = ANY(%s)",
        (list(changed),),
    ).fetchall()
    return dict(rows)


def wait_for_checkpoint(
    catalog: Catalog, names: LakeNames, checkpoint: Checkpoint, cursor: int, timeout_seconds: int
) -> CapturedCheckpoint:
    """Wait until bronze holds the checkpoint's source transaction and every earlier one, whole."""
    source_tx_id = checkpoint.source_tx_id
    deadline = time.monotonic() + timeout_seconds
    problem = (
        "its END marker has not arrived. Look at Debezium and at the bronze writer: is each of them "
        "running, and what does its log say?"
    )
    while True:
        # Only the marker at first. It is one row, and what is pending can be the whole of bronze.
        marker = end_marker(catalog, names, source_tx_id, cursor)
        if marker is not None:
            rows = pending_rows(catalog, names, cursor, last_lsn=marker["lsn"])
            transactions = assemble(rows, cursor)
            # `assemble` stops at the first transaction that is not complete. If it got as far as
            # the checkpoint, there is none before it.
            if transactions and transactions[-1].source_tx_id == source_tx_id:
                return CapturedCheckpoint(transactions, marker["source_ts"])
            problem = (
                f"events of source transaction {_first_incomplete(rows, transactions)} are missing, "
                "although its END marker is there. Look at the log of the bronze writer."
            )
        if time.monotonic() > deadline:
            raise CheckpointNotCaptured(
                f"checkpoint {checkpoint.id} (source transaction {source_tx_id}) is not in bronze "
                f"after {timeout_seconds} s: {problem}"
            )
        time.sleep(POLL_SECONDS)


def _first_incomplete(rows: Sequence[dict[str, Any]], complete: Sequence[SourceTransaction]) -> int:
    applied = {transaction.end_lsn for transaction in complete}
    markers = [row for row in rows if row["op"] == "END" and row["lsn"] not in applied]
    return int(min(markers, key=lambda row: row["lsn"])["source_tx_id"])
