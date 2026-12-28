"""One run: read, assemble, write to a branch, audit, then publish or block.

Readers of silver see nothing of a run until `publish` moves `main`. If anything before that
fails, or the process dies, `main` is exactly as it was.

Publishing is three commits, so the process can also die in the middle of it. The next run then
finishes that publish before it does anything else (`publish.recover`).
"""

from __future__ import annotations

import enum
import uuid
from dataclasses import dataclass

import psycopg
from pyiceberg.catalog import Catalog

from lake.applier.assembly import UnsupportedChange, assemble
from lake.applier.branches import drop_audit_branches, write_branches
from lake.applier.bronze_reader import has_snapshot_reads, pending_rows
from lake.applier.lock import holds_run_lock, run_lock
from lake.applier.publish import PublishRejected, finish_publish, recover, require_ancestors
from lake.applier.run_records import BLOCKED, COMPLETE, PUBLISHING, append_record, latest_cursor
from lake.applier.silver_rows import silver_rows
from lake.audit.gate import audit
from lake.crashpoints import crash_point
from lake.settings import load_stack_settings
from lake.tables import LakeNames
from source.connection import SourceSettings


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


def run(catalog: Catalog, names: LakeNames, source: SourceSettings | None = None) -> RunResult:
    """One run, from the lock to the last run record. Without `source`, the source database is the
    one in `.env` and the environment.

    Raises `AnotherRunIsActive` if there is one, and `PublishRejected` if an earlier publish cannot
    be finished.
    """
    # One connection holds the lock from the first step to the last. Without it, two runs could
    # each move some of the three tables.
    with run_lock(source or load_stack_settings().source) as conn:
        recover(catalog, names)
        return _apply(catalog, names, conn)


def _apply(catalog: Catalog, names: LakeNames, conn: psycopg.Connection) -> RunResult:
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

    # Check all that can be checked before the `publishing` record: from then on, every later run
    # has to finish this publish before it does anything else.
    rejected = _not_publishable(catalog, conn, targets)
    if rejected:
        append_record(
            catalog,
            names,
            run_id=run_id,
            state=BLOCKED,
            cursor=cursor,
            reason=rejected,
            targets=targets,
            checks=checks,
        )
        return RunResult(run_id, Outcome.BLOCKED, count, rejected)

    crash_point("run.before_publishing_record")
    publishing = append_record(
        catalog,
        names,
        run_id=run_id,
        state=PUBLISHING,
        cursor=transactions[-1].end_lsn,  # where the next run starts, once this one is complete
        targets=targets,
        checks=checks,
    )
    crash_point("run.after_publishing_record")
    closed = finish_publish(catalog, names, publishing)
    outcome = Outcome.PUBLISHED if closed["state"] == COMPLETE else Outcome.BLOCKED
    return RunResult(run_id, outcome, count, closed["reason"])


def _not_publishable(catalog: Catalog, conn: psycopg.Connection, targets: dict[str, int]) -> str | None:
    """Why this run may not publish, or None if it may."""
    if not holds_run_lock(conn):
        # The connection dropped at some point. Another run may have started since, and may be
        # publishing right now.
        return "the run's lock was lost: its connection to the source database dropped"
    try:
        require_ancestors(catalog, targets)
    except PublishRejected as error:
        return f"publish rejected: {error}"
    return None
