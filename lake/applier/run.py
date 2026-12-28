"""One run: checkpoint, read, assemble, write to a branch, audit, then publish or block.

Readers of silver see nothing of a run until `publish` moves `main`. If anything before that
fails, or the process dies, `main` is exactly as it was.

There is no lock and no recovery yet (SPEC.md, "Applier and audit gate"). A run that dies between
the publish commits and its `complete` record leaves tables ahead of the cursor.
The next run applies the same rows again: accounts are upserted, which is harmless, but repeated
entries or lines fail check I8, and every later run is blocked. Milestone 3a makes such a publish
finishable.
"""

from __future__ import annotations

import enum
import uuid
from dataclasses import dataclass

from pyiceberg.catalog import Catalog

from lake.applier.assembly import UnsupportedChange
from lake.applier.branches import drop_audit_branches, write_branches
from lake.applier.bronze_reader import has_snapshot_reads
from lake.applier.checkpoint import (
    TIMEOUT_SECONDS,
    SchemaMismatch,
    take_checkpoint,
    wait_for_checkpoint,
)
from lake.applier.publish import PublishRejected, publish
from lake.applier.run_records import BLOCKED, COMPLETE, append_record, latest_cursor
from lake.applier.silver_rows import silver_rows
from lake.audit import source_schema
from lake.audit.gate import CheckResult, audit
from lake.settings import load_stack_settings
from lake.tables import LakeNames
from source.connection import RUN, SourceSettings, connect


class Outcome(enum.Enum):
    PUBLISHED = "published"
    BLOCKED = "blocked"


@dataclass(frozen=True)
class RunResult:
    run_id: str
    outcome: Outcome
    # How many source transactions the run applied, or tried to. Its own checkpoint is one.
    transactions: int = 0
    reason: str | None = None


def run(
    catalog: Catalog,
    names: LakeNames,
    source: SourceSettings | None = None,
    *,
    checkpoint_timeout_seconds: int = TIMEOUT_SECONDS,
) -> RunResult:
    """One run against `source`, or against the source database of the stack if none is given.

    Raises `CheckpointNotCaptured` if change capture does not deliver the checkpoint in time. There
    is no run record then, and `main` is untouched."""
    run_id = uuid.uuid4().hex
    drop_audit_branches(catalog, names)
    cursor = latest_cursor(catalog, names)

    # Fix the point in the source at which this run compares.
    with connect(source or load_stack_settings().source, RUN, autocommit=True) as conn:
        try:
            checkpoint = take_checkpoint(conn)
        except SchemaMismatch as error:
            # Before bronze is read: with another schema, nothing says what its rows mean.
            reason = f"failed checks: {source_schema.CHECK}"
            append_record(
                catalog,
                names,
                run_id=run_id,
                state=BLOCKED,
                cursor=cursor,
                reason=reason,
                checks=[CheckResult(source_schema.CHECK, error.offending)],
            )
            return RunResult(run_id, Outcome.BLOCKED, 0, reason)

    # Read and assemble. Whole source transactions only, in commit order, up to the checkpoint.
    captured = wait_for_checkpoint(catalog, names, checkpoint, cursor, checkpoint_timeout_seconds)
    transactions, committed_at = captured.transactions, captured.committed_at
    if has_snapshot_reads(catalog, names):
        reason = "bronze holds a snapshot-read event; capture must start with snapshot.mode=no_data"
        append_record(
            catalog,
            names,
            run_id=run_id,
            state=BLOCKED,
            cursor=cursor,
            reason=reason,
            checkpoint_id=checkpoint.id,
            checkpoint_committed_at=committed_at,
        )
        return RunResult(run_id, Outcome.BLOCKED, 0, reason)
    count = len(transactions)
    try:
        rows = silver_rows(transactions)
    except UnsupportedChange as error:
        reason = str(error)
        append_record(
            catalog,
            names,
            run_id=run_id,
            state=BLOCKED,
            cursor=cursor,
            reason=reason,
            checkpoint_id=checkpoint.id,
            checkpoint_committed_at=committed_at,
        )
        return RunResult(run_id, Outcome.BLOCKED, count, reason)

    # Write to a branch of each table, and audit exactly the snapshots that would be published.
    targets = write_branches(catalog, names, run_id, rows)
    checks = audit(catalog, names, targets, checkpoint)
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
            checkpoint_id=checkpoint.id,
            checkpoint_committed_at=committed_at,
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
            checkpoint_id=checkpoint.id,
            checkpoint_committed_at=committed_at,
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
        checkpoint_id=checkpoint.id,
        checkpoint_committed_at=committed_at,
    )
    return RunResult(run_id, Outcome.PUBLISHED, count)
