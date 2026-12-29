"""The audit gate: run every check against the snapshots a run wants to publish.

Each check is one SQL file in `checks/` that returns the rows breaking its rule, so an empty
result means the check passed. The gate reads through PyIceberg, by snapshot id, and hands the
rows to an in-memory DuckDB; it does not use DuckDB's Iceberg extension (SPEC.md).

The I checks look at silver, S1 and S2 compare it with the numbers of the run's checkpoint, and C4
and I7 look at the changes themselves, one source transaction at a time. Not here: C1 to C3, which
judge single rows (`lake/applier/validate.py`), and C5, which runs in Postgres, in the checkpoint's
transaction (`source_schema.py`).

What the SQL files can read:

- `accounts`, `journal_entries`, `journal_lines`: the snapshots under audit;
- `events`: the change events the run applies;
- `checkpoint_totals`, `checkpoint_balances`: the numbers of the checkpoint;
- `quarantined_events`: the change events of every source transaction that is in quarantine, and
  two views on them, `quarantined_lines` and `degraded_accounts` (the files in `views/`).
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog

from lake.applier.assembly import ChangeEvent, SourceTransaction
from lake.applier.checkpoint import Checkpoint
from lake.duckdb_extensions import connect_duckdb
from lake.tables import LakeNames

CHECKS_DIR = Path(__file__).resolve().parent / "checks"
VIEWS_DIR = Path(__file__).resolve().parent / "views"
VIEWS = ("quarantined_lines", "degraded_accounts")
# Run on the changes alone, before anything is written.
CHANGE_CHECK = "C4"
# Run after the write, all of them, on the snapshots that would be published.
CHECKS = ("I1", "I2", "I3", "I4", "I5", "I6", "I7", "I8", "S1", "S2")

EVENT_SCHEMA = pa.schema(
    [
        ("source_tx_id", pa.int64()),
        ("source_table", pa.string()),
        ("op", pa.string()),
        ("lsn", pa.int64()),
        ("key", pa.string()),
        ("before", pa.string()),  # row images as JSON text, as in bronze
        ("after", pa.string()),
    ]
)


@dataclass(frozen=True)
class CheckResult:
    check: str
    # The rows that break the rule, as the check's SQL returns them.
    offending: list[dict[str, Any]]

    @property
    def passed(self) -> bool:
        return not self.offending


@dataclass(frozen=True)
class Audit:
    checks: list[CheckResult]
    # Accounts that a quarantined source transaction touches. I5 and S2 skip them.
    degraded_accounts: list[int]


def audit(
    catalog: Catalog,
    names: LakeNames,
    targets: Mapping[str, int],
    checkpoint: Checkpoint,
    applied: Sequence[SourceTransaction],
    quarantined: Iterable[ChangeEvent],
) -> Audit:
    """Check the snapshots in `targets`, which maps each silver table to a snapshot id.

    `applied` is what the run wrote into them. `quarantined` is every event in quarantine: those of
    earlier runs that completed, and this run's.
    """
    return run_checks(
        {
            # The checks name the tables as the source does: accounts, journal_entries, ...
            name.split(".")[1]: catalog.load_table(name).scan(snapshot_id=targets[name]).to_arrow()
            for name in names.silver
        },
        checkpoint,
        applied,
        quarantined,
    )


def run_checks(
    tables: Mapping[str, pa.Table],
    checkpoint: Checkpoint,
    applied: Sequence[SourceTransaction] = (),
    quarantined: Iterable[ChangeEvent] = (),
) -> Audit:
    with connect_duckdb() as conn:
        inputs = {
            **tables,
            **checkpoint_tables(checkpoint),
            "events": event_table(event for transaction in applied for event in transaction.events),
            "quarantined_events": event_table(quarantined),
        }
        for name, table in inputs.items():
            conn.register(name, table)
        for view in VIEWS:
            conn.execute(f"CREATE VIEW {view} AS {(VIEWS_DIR / f'{view}.sql').read_text(encoding='utf-8')}")
        degraded = conn.execute("SELECT account_id FROM degraded_accounts ORDER BY account_id").fetchall()
        return Audit([_run_check(conn, check) for check in CHECKS], [row[0] for row in degraded])


def check_changes(transactions: Sequence[SourceTransaction]) -> CheckResult:
    """C4, on changes that nobody has written anywhere yet."""
    with connect_duckdb() as conn:
        conn.register("events", event_table(event for tx in transactions for event in tx.events))
        return _run_check(conn, CHANGE_CHECK)


def _run_check(conn: duckdb.DuckDBPyConnection, check: str) -> CheckResult:
    cursor = conn.execute((CHECKS_DIR / f"{check}.sql").read_text(encoding="utf-8"))
    columns = [column[0] for column in cursor.description or []]
    return CheckResult(check, [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()])


def event_table(events: Iterable[ChangeEvent]) -> pa.Table:
    return pa.Table.from_pylist(
        [
            {
                "source_tx_id": event.source_tx_id,
                "source_table": event.source_table,
                "op": event.op,
                "lsn": event.lsn,
                "key": event.key,
                "before": image_text(event.before),
                "after": image_text(event.after),
            }
            for event in events
        ],
        schema=EVENT_SCHEMA,
    )


def image_text(image: dict[str, Any] | None) -> str | None:
    return None if image is None else json.dumps(image, ensure_ascii=False)


def checkpoint_tables(checkpoint: Checkpoint) -> dict[str, pa.Table]:
    """The checkpoint's numbers as two small tables, for S1 and S2."""
    totals = {"lines": checkpoint.line_count}
    for currency, (debits, credits_) in checkpoint.totals.items():
        totals[f"{currency} debits"] = debits
        totals[f"{currency} credits"] = credits_
    return {
        "checkpoint_totals": pa.table(
            # Arrow has no 128-bit integer. A decimal without decimal places holds a total that has
            # outgrown 64 bits, and holds it exactly.
            {
                "total": pa.array(totals.keys(), pa.string()),
                "amount": pa.array(totals.values(), pa.decimal128(38, 0)),
            }
        ),
        "checkpoint_balances": pa.table(
            {
                "account_id": pa.array(checkpoint.balances.keys(), pa.int64()),
                "balance_minor": pa.array(checkpoint.balances.values(), pa.int64()),
            }
        ),
    }
