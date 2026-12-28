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

from lake.audit.gate import CheckResult
from lake.tables import AUDIT_RUNS, LakeNames, arrow_table

# A run that passed its audit writes `publishing` before it moves the first table and `complete`
# after the last. `publishing` without a later record of the same run is a publish that died half
# way, and the next run finishes it.
PUBLISHING = "publishing"
COMPLETE = "complete"
BLOCKED = "blocked"


def records(catalog: Catalog, names: LakeNames) -> list[dict[str, Any]]:
    """Every record, oldest first."""
    rows: list[dict[str, Any]] = catalog.load_table(names.audit_runs).scan().to_arrow().to_pylist()
    return sorted(rows, key=lambda row: row["seq"])


def latest_cursor(catalog: Catalog, names: LakeNames) -> int:
    """The LSN of the END marker of the last applied source transaction; 0 before the first run."""
    complete = [row for row in records(catalog, names) if row["state"] == COMPLETE]
    return int(complete[-1]["cursor_lsn"]) if complete else 0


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
) -> None:
    # `seq` is computed from the same loaded table that is appended to, and the table has no
    # commit retries. If another run appended in between, this commit fails instead of writing
    # the same `seq` a second time.
    table = catalog.load_table(names.audit_runs)
    used = table.scan(selected_fields=("seq",)).to_arrow()["seq"].to_pylist()
    snapshots = targets or {}
    row = {
        "seq": max(used, default=0) + 1,
        "run_id": run_id,
        "state": state,
        "reason": reason,
        "cursor_lsn": cursor,
        "checkpoint_id": checkpoint_id,
        "accounts_snapshot_id": snapshots.get(names.silver_accounts),
        "entries_snapshot_id": snapshots.get(names.silver_entries),
        "lines_snapshot_id": snapshots.get(names.silver_lines),
        "check_results": json.dumps({check.check: check.offending for check in checks}, default=str),
        "checkpoint_committed_at": checkpoint_committed_at,
        "recorded_at": datetime.now(UTC),
    }
    table.append(arrow_table(AUDIT_RUNS, [row]))
