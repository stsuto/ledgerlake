"""`ops.audit_runs`: one row per state change of a run, only ever appended.

The latest `complete` record is what the lake knows about itself: how far the source has been
applied (the cursor), and which three snapshots belong together.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from pyiceberg.catalog import Catalog
from pyiceberg.table import Table

from lake.audit.gate import CheckResult
from lake.tables import AUDIT_RUNS, LakeNames, arrow_table

# A run that passed its audit writes `publishing` before it moves the first table and `complete`
# after the last. `publishing` without a later record of the same run is a publish that died half
# way, and the next run finishes it.
PUBLISHING = "publishing"
COMPLETE = "complete"
BLOCKED = "blocked"

Record = dict[str, Any]  # one row of ops.audit_runs

# In the order of `LakeNames.silver`.
SNAPSHOT_COLUMNS = ("accounts_snapshot_id", "entries_snapshot_id", "lines_snapshot_id")


def records(catalog: Catalog, names: LakeNames) -> list[Record]:
    """Every record, oldest first."""
    return _records(catalog.load_table(names.audit_runs))


def complete_runs(catalog: Catalog, names: LakeNames) -> list[str]:
    """The ids of the runs that published. Only what these runs quarantined counts."""
    return [row["run_id"] for row in records(catalog, names) if row["state"] == COMPLETE]


def latest_cursor(catalog: Catalog, names: LakeNames) -> int:
    """The LSN of the END marker of the last applied source transaction; 0 before the first run."""
    return _cursor(records(catalog, names))


def unfinished_publishes(catalog: Catalog, names: LakeNames) -> list[Record]:
    """The `publishing` records without a later record of the same run, oldest first.

    Not simply "the newest record, if it is `publishing`": a run that lost its lock can append
    `blocked` after the `publishing` of the run that took over, and would hide it.
    """
    last_of_run = {row["run_id"]: row for row in records(catalog, names)}
    unfinished = [row for row in last_of_run.values() if row["state"] == PUBLISHING]
    return sorted(unfinished, key=lambda row: row["seq"])


def closing_record(catalog: Catalog, names: LakeNames, publishing: Record) -> Record | None:
    """The record that closed this publish, or None while it is open."""
    return _closing(records(catalog, names), publishing)


def record_targets(names: LakeNames, record: Record) -> dict[str, int]:
    """The three snapshots of a record, by table, in publishing order."""
    return {name: record[column] for name, column in zip(names.silver, SNAPSHOT_COLUMNS, strict=True)}


def append_record(
    catalog: Catalog,
    names: LakeNames,
    *,
    run_id: str,
    state: str,
    cursor: int,
    reason: str | None = None,
    targets: Mapping[str, int] | None = None,
    checks: Sequence[CheckResult] = (),
    checkpoint_id: str | None = None,
    checkpoint_committed_at: datetime | None = None,
    quarantined: Sequence[int] = (),
    degraded_accounts: Sequence[int] = (),
) -> Record:
    table = catalog.load_table(names.audit_runs)
    snapshots = targets or {}
    row = {
        "run_id": run_id,
        "state": state,
        "reason": reason,
        "cursor_lsn": cursor,
        "checkpoint_id": checkpoint_id,
        "accounts_snapshot_id": snapshots.get(names.silver_accounts),
        "entries_snapshot_id": snapshots.get(names.silver_entries),
        "lines_snapshot_id": snapshots.get(names.silver_lines),
        "check_results": json.dumps({check.check: check.offending for check in checks}, default=str),
        "quarantined_source_txs": json.dumps(list(quarantined)),  # by this run
        "degraded_accounts": json.dumps(list(degraded_accounts)),  # by every run so far
        "checkpoint_committed_at": checkpoint_committed_at,
    }
    return _append(table, _records(table), row)


def close_publish(
    catalog: Catalog, names: LakeNames, publishing: Record, state: str, reason: str | None = None
) -> Record:
    """Append the record that ends a publish: a copy of its `publishing` record with a new state.

    Only if nobody has closed it before. A run that lost its lock can be overtaken: another run
    finishes its publish, publishes more, and moves the cursor on. A second `complete` record with
    the old cursor would then be the newest one, and the next run would apply rows again that
    silver already has. Looking and appending use one loaded table, so a record that arrives in
    between makes the commit fail.
    """
    table = catalog.load_table(names.audit_runs)
    existing = _records(table)
    closed = _closing(existing, publishing)
    if closed is not None:
        return closed
    # The `publishing` record names the cursor of after the publish. A blocked run has not got there.
    cursor = publishing["cursor_lsn"] if state == COMPLETE else _cursor(existing)
    row = {**publishing, "state": state, "reason": reason, "cursor_lsn": cursor}
    return _append(table, existing, row)


def _append(table: Table, existing: list[Record], row: Record) -> Record:
    # `seq` is computed from the same loaded table that is appended to, and the table has no
    # commit retries. If another run appended in between, this commit fails instead of writing
    # the same `seq` a second time.
    row = {**row, "seq": existing[-1]["seq"] + 1 if existing else 1, "recorded_at": datetime.now(UTC)}
    table.append(arrow_table(AUDIT_RUNS, [row]))
    return row


def _records(table: Table) -> list[Record]:
    rows: list[Record] = table.scan().to_arrow().to_pylist()
    return sorted(rows, key=lambda row: row["seq"])


def _cursor(existing: list[Record]) -> int:
    complete = [row for row in existing if row["state"] == COMPLETE]
    return int(complete[-1]["cursor_lsn"]) if complete else 0


def _closing(existing: list[Record], publishing: Record) -> Record | None:
    later = [
        row for row in existing if row["run_id"] == publishing["run_id"] and row["seq"] > publishing["seq"]
    ]
    return later[0] if later else None
