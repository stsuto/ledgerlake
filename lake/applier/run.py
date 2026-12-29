"""One run: lock, recover, checkpoint, read, write to a branch, audit, then publish or block.

Readers of silver see nothing of a run until `publish` moves `main`. If anything before that
fails, or the process dies, `main` is exactly as it was.

Publishing is three commits, so the process can also die in the middle of it. The next run then
finishes that publish before it does anything else (`publish.recover`).
"""

from __future__ import annotations

import enum
import uuid
from dataclasses import dataclass
from typing import Any

import psycopg
from pyiceberg.catalog import Catalog

from lake.applier.assembly import UnsupportedChange
from lake.applier.branches import drop_audit_branches, write_branches
from lake.applier.bronze_reader import has_snapshot_reads
from lake.applier.checkpoint import (
    TIMEOUT_SECONDS,
    LedgerBusy,
    SchemaMismatch,
    limit_lock_wait,
    take_checkpoint,
    wait_for_checkpoint,
)
from lake.applier.lock import holds_run_lock, run_lock
from lake.applier.publish import PublishRejected, finish_publish, recover, require_ancestors
from lake.applier.run_records import BLOCKED, COMPLETE, PUBLISHING, append_record, latest_cursor
from lake.applier.silver_rows import silver_rows
from lake.audit import source_schema
from lake.audit.gate import CheckResult, audit
from lake.crashpoints import crash_point
from lake.settings import load_stack_settings
from lake.tables import LakeNames
from source.connection import SourceSettings

LOCK_LOST = "the run's lock was lost: its connection to the source database dropped"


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

    Four things end a run without a result, and without a record of its own: `AnotherRunIsActive`,
    `LedgerBusy` when a writer keeps the checkpoint from its locks, `CheckpointNotCaptured` when
    change capture does not deliver the checkpoint in time, and `PublishRejected` when a publish
    has moved some tables and cannot move the others.
    """
    # One connection holds the lock from the first step to the last. Without it, two runs could
    # each move some of the three tables.
    with run_lock(source or load_stack_settings().source) as conn:
        recover(catalog, names)
        # Only now: until its publish is finished, the branches of a dead run are evidence.
        drop_audit_branches(catalog, names)
        return _apply(catalog, names, conn, checkpoint_timeout_seconds)


def _apply(catalog: Catalog, names: LakeNames, conn: psycopg.Connection, timeout_seconds: int) -> RunResult:
    run_id = uuid.uuid4().hex
    cursor = latest_cursor(catalog, names)

    def block(reason: str, transactions: int = 0, **found: Any) -> RunResult:
        # The cursor stays where it was, so the next run reads the same transactions again.
        append_record(catalog, names, run_id=run_id, state=BLOCKED, cursor=cursor, reason=reason, **found)
        return RunResult(run_id, Outcome.BLOCKED, transactions, reason)

    # Fix the point in the source at which this run compares.
    limit_lock_wait(conn, timeout_seconds)
    try:
        checkpoint = take_checkpoint(conn)
    except SchemaMismatch as error:
        # Before bronze is read: with another schema, nothing says what its rows mean.
        check = CheckResult(source_schema.CHECK, error.offending)
        return block(f"failed checks: {check.check}", checks=[check])
    except psycopg.errors.LockNotAvailable as error:
        raise LedgerBusy(
            f"the ledger tables could not be locked after {timeout_seconds} s: a session has written "
            "to them and has not ended its transaction. Look for it in pg_stat_activity."
        ) from error
    crash_point("run.after_checkpoint")

    # Read and assemble. Whole source transactions only, in commit order, up to the checkpoint.
    captured = wait_for_checkpoint(catalog, names, checkpoint, cursor, timeout_seconds)
    count = len(captured.transactions)
    found: dict[str, Any] = {
        "checkpoint_id": checkpoint.id,
        "checkpoint_committed_at": captured.committed_at,
    }
    # The wait can be long, and another run may have started in it. This run must not write to the
    # silver tables then, not even to its own branch: every commit to a table changes its metadata,
    # and could make a commit of the run that has the lock now fail.
    if not holds_run_lock(conn):
        return block(LOCK_LOST, count, **found)
    if has_snapshot_reads(catalog, names):
        return block(
            "bronze holds a snapshot-read event; capture must start with snapshot.mode=no_data", **found
        )
    try:
        rows = silver_rows(captured.transactions)
    except UnsupportedChange as error:
        return block(str(error), count, **found)

    # Write to a branch of each table, and audit exactly the snapshots that would be published.
    targets = write_branches(catalog, names, run_id, rows)
    checks = audit(catalog, names, targets, checkpoint, captured.transactions, []).checks
    found |= {"targets": targets, "checks": checks}
    failed = [check.check for check in checks if not check.passed]
    if failed:
        return block(f"failed checks: {', '.join(failed)}", count, **found)

    # Check all that can be checked before the `publishing` record: from then on, every later run
    # has to finish this publish before it does anything else.
    if not holds_run_lock(conn):
        # Another run may have started since, and may be publishing right now.
        return block(LOCK_LOST, count, **found)
    try:
        require_ancestors(catalog, targets)
    except PublishRejected as error:
        return block(f"publish rejected: {error}", count, **found)

    crash_point("run.before_publishing_record")
    publishing = append_record(
        catalog,
        names,
        run_id=run_id,
        state=PUBLISHING,
        cursor=captured.transactions[-1].end_lsn,  # where the next run starts once this one is complete
        **found,
    )
    crash_point("run.after_publishing_record")
    closed = finish_publish(catalog, names, publishing)
    outcome = Outcome.PUBLISHED if closed["state"] == COMPLETE else Outcome.BLOCKED
    return RunResult(run_id, outcome, count, closed["reason"])
