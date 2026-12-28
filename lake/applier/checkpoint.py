"""The checkpoint: one exact point in the source at which a run compares silver with Postgres.

The source moves and the lake lags behind it. The run therefore writes a row into the source
and reads the ledger's numbers in the same transaction. Change capture delivers that row like any
other, so its place in commit order says exactly which source transactions the numbers include.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any, NamedTuple

import psycopg
from psycopg.types.json import Jsonb

from lake.audit.source_schema import offending_columns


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


def take_checkpoint(conn: psycopg.Connection) -> Checkpoint:
    """Write a checkpoint in one transaction. `conn` is in autocommit mode, as `ledger_run`."""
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
    row = conn.execute(
        "SELECT pg_current_xact_id()::text::bigint, (SELECT count(*) FROM journal_lines)"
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
