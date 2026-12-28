"""One run: read, assemble, write to a branch, audit, then publish or block.

Readers of silver see nothing of a run until `publish` moves `main`. If anything before that
fails, or the process dies, `main` is exactly as it was.

Milestone 2 has no checkpoint, no lock and no recovery (SPEC.md, "Applier and audit gate"). A run
that dies between the publish commits and its `complete` record leaves tables ahead of the cursor.
The next run applies the same rows again: accounts are upserted, which is harmless, but repeated
entries or lines fail check I8, and every later run is blocked. Milestone 3a makes such a publish
finishable.
"""

from __future__ import annotations

import enum
import uuid
from dataclasses import dataclass

from pyiceberg.catalog import Catalog

from lake.applier.assembly import UnsupportedChange, assemble
from lake.applier.branches import drop_audit_branches, write_branches
from lake.applier.bronze_reader import has_snapshot_reads, pending_rows
from lake.applier.publish import PublishRejected, publish
from lake.applier.run_records import BLOCKED, COMPLETE, append_record, latest_cursor
from lake.applier.silver_rows import silver_rows
from lake.audit.gate import audit
from lake.tables import LakeNames


class Outcome(enum.Enum):
    PUBLISHED = "published"
    NOTHING_TO_APPLY = "nothing to apply"
    BLOCKED = "blocked"


@dataclass(frozen=True)
class RunResult:
    run_id: str
    outcome: Outcome
    # How many source transactions the run applied, or tried to.
    transactions: int = 0
    reason: str | None = None


def run(catalog: Catalog, names: LakeNames) -> RunResult:
    run_id = uuid.uuid4().hex
    drop_audit_branches(catalog, names)

    # Read and assemble. Whole source transactions only, in commit order.
    cursor = latest_cursor(catalog, names)
    if has_snapshot_reads(catalog, names):
        reason = "bronze holds a snapshot-read event; capture must start with snapshot.mode=no_data"
        append_record(catalog, names, run_id=run_id, state=BLOCKED, cursor=cursor, reason=reason)
        return RunResult(run_id, Outcome.BLOCKED, 0, reason)
    transactions = assemble(pending_rows(catalog, names, cursor), cursor)
    if not transactions:
        return RunResult(run_id, Outcome.NOTHING_TO_APPLY)
    count = len(transactions)
    try:
        rows = silver_rows(transactions)
    except UnsupportedChange as error:
        reason = str(error)
        append_record(catalog, names, run_id=run_id, state=BLOCKED, cursor=cursor, reason=reason)
        return RunResult(run_id, Outcome.BLOCKED, count, reason)

    # Write to a branch of each table, and audit exactly the snapshots that would be published.
    targets = write_branches(catalog, names, run_id, rows)
    checks = audit(catalog, names, targets)
    failed = [check.check for check in checks if not check.passed]
    if failed:
        # The cursor stays where it was, so the next run reads the same transactions again.
        reason = f"failed checks: {', '.join(failed)}"
        append_record(
            catalog,
            names,
            run_id=run_id,
            state=BLOCKED,
            cursor=cursor,
            reason=reason,
            targets=targets,
            checks=checks,
        )
        return RunResult(run_id, Outcome.BLOCKED, count, reason)

    try:
        publish(catalog, targets)
    except PublishRejected as error:
        if error.published:
            # Some tables have moved and some have not. No record can make that right.
            raise
        reason = f"publish rejected: {error}"
        append_record(
            catalog,
            names,
            run_id=run_id,
            state=BLOCKED,
            cursor=cursor,
            reason=reason,
            targets=targets,
            checks=checks,
        )
        return RunResult(run_id, Outcome.BLOCKED, count, reason)

    # The new cursor is written last. Until this record exists the run does not count as done.
    append_record(
        catalog,
        names,
        run_id=run_id,
        state=COMPLETE,
        cursor=transactions[-1].end_lsn,
        targets=targets,
        checks=checks,
    )
    return RunResult(run_id, Outcome.PUBLISHED, count)
