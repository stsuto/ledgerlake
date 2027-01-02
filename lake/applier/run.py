"""One run: lock, recover, checkpoint, read, validate, write to a branch, audit, publish or block.

Readers of silver see nothing of a run until `publish` moves `main`. If anything before that
fails, or the process dies, `main` is exactly as it was.

Publishing is three commits, so the process can also die in the middle of it. The next run then
finishes that publish before it does anything else (`publish.recover`).
"""

from __future__ import annotations

import enum
import uuid
from dataclasses import dataclass
from pathlib import Path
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
    entries_with_lines,
    limit_lock_wait,
    take_checkpoint,
    wait_for_checkpoint,
)
from lake.applier.lock import holds_run_lock, run_lock
from lake.applier.publish import PublishRejected, finish_publish, recover, require_ancestors
from lake.applier.quarantine import (
    Rejected,
    published_ids,
    quarantined_events,
    set_aside_resolved,
    write_rejected,
)
from lake.applier.resolve import resolutions
from lake.applier.run_records import (
    BLOCKED,
    COMPLETE,
    PUBLISHING,
    append_record,
    complete_runs,
    latest_cursor,
)
from lake.applier.silver_rows import silver_rows
from lake.applier.validate import validate
from lake.audit import source_schema
from lake.audit.gate import CheckResult, audit, check_changes
from lake.audit.incident import Incident, write_report
from lake.audit.reproduce import tables_without_rows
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
    # Those it did not apply. They are in quarantine for good if the run published.
    quarantined: tuple[Rejected, ...] = ()
    report: Path | None = None  # the incident report, if a check blocked the run


def run(
    catalog: Catalog,
    names: LakeNames,
    source: SourceSettings | None = None,
    *,
    checkpoint_timeout_seconds: int = TIMEOUT_SECONDS,
) -> RunResult:
    """One run against `source`, or against the source database of the stack if none is given.

    Five things end a run without a result, and without a record of its own: `AnotherRunIsActive`,
    `LedgerBusy` when a writer keeps the checkpoint from its locks, `CheckpointNotCaptured` when
    change capture does not deliver the checkpoint in time, `ReusedTransactionId` when two source
    transactions that it would apply have one id, and `PublishRejected` when a publish has moved some
    tables and cannot move the others. A lost connection to the source and a commit
    that conflicts with another process's pass through as the errors of their libraries.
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
    earlier_runs = complete_runs(catalog, names)
    # What goes into the run record, filled in as the run finds it out.
    found: dict[str, Any] = {}
    count = 0
    rejected: list[Rejected] = []

    def block(reason: str, report: Path | None = None) -> RunResult:
        # The cursor stays where it was, so the next run reads the same transactions again.
        append_record(catalog, names, run_id=run_id, state=BLOCKED, cursor=cursor, reason=reason, **found)
        return RunResult(run_id, Outcome.BLOCKED, count, reason, tuple(rejected), report)

    def block_on_checks(checks: list[CheckResult], **details: Any) -> RunResult:
        reason = f"failed checks: {', '.join(check.check for check in checks if not check.passed)}"
        found["checks"] = checks
        # The report first. A run that dies in between has a report without a record, and the next
        # run is blocked again. The other way round, a blocked run could have no report.
        incident = Incident(
            run_id=run_id,
            names=names,
            reason=reason,
            checks=checks,
            cursor=cursor,
            quarantined=rejected,
            **details,
        )
        return block(reason, write_report(incident))

    # Fix the point in the source at which this run compares.
    limit_lock_wait(conn, timeout_seconds)
    try:
        checkpoint = take_checkpoint(conn)
    except SchemaMismatch as error:
        # Before bronze is read: with another schema, nothing says what its rows mean.
        return block_on_checks([CheckResult(source_schema.CHECK, error.offending)])
    except psycopg.errors.LockNotAvailable as error:
        raise LedgerBusy(
            f"the ledger tables could not be locked after {timeout_seconds} s: a session has written "
            "to them and has not ended its transaction. Look for it in pg_stat_activity."
        ) from error
    crash_point("run.after_checkpoint")

    # Read and assemble. Whole source transactions only, in commit order, up to the checkpoint.
    captured = wait_for_checkpoint(catalog, names, checkpoint, cursor, timeout_seconds)
    last_lsn = captured.transactions[-1].end_lsn
    count = len(captured.transactions)
    found |= {"checkpoint_id": checkpoint.id, "checkpoint_committed_at": captured.committed_at}
    # The wait can be long, and another run may have started in it. This run must not write to the
    # silver tables then, not even to its own branch: every commit to a table changes its metadata,
    # and could make a commit of the run that has the lock now fail.
    if not holds_run_lock(conn):
        return block(LOCK_LOST)
    if has_snapshot_reads(catalog, names):
        return block("bronze holds a snapshot-read event; capture must start with snapshot.mode=no_data")

    # Decide what is applied. C4 comes before the row contracts, so that a delete cannot disappear
    # into quarantine behind a malformed row of the same source transaction.
    transactions, rejected = set_aside_resolved(captured.transactions, resolutions(catalog, names))
    changes = check_changes(transactions)
    where = {"checkpoint_id": checkpoint.id, "checkpoint_lsn": last_lsn}
    if not changes.passed:
        still_in_source = entries_with_lines(conn, transactions)
        return block_on_checks([changes], transactions=transactions, still_in_source=still_in_source, **where)
    try:
        transactions, broken = validate(transactions, *published_ids(catalog, names))
    except UnsupportedChange as error:
        return block(str(error))  # C4 let something through that silver cannot take
    rejected = [*rejected, *broken]
    count = len(transactions)
    found["quarantined"] = [item.transaction.source_tx_id for item in rejected]
    write_rejected(catalog, names, run_id, rejected)
    crash_point("run.after_quarantine")
    try:
        rows = silver_rows(transactions)
    except UnsupportedChange as error:
        return block(str(error))

    # Write to a branch of each table, and audit exactly the snapshots that would be published.
    targets = write_branches(catalog, names, run_id, rows)
    found["targets"] = targets
    in_quarantine = [
        *quarantined_events(catalog, names, earlier_runs),
        *(event for item in rejected for event in item.transaction.events),
    ]
    result = audit(catalog, names, targets, checkpoint, transactions, in_quarantine)
    checks = [changes, *result.checks]
    found |= {"checks": checks, "degraded_accounts": result.degraded_accounts}
    if not all(check.passed for check in checks):
        return block_on_checks(
            checks,
            transactions=transactions,
            targets=targets,
            empty_tables=tables_without_rows(catalog, targets),
            degraded_accounts=result.degraded_accounts,
            **where,
        )

    # Check all that can be checked before the `publishing` record: from then on, every later run
    # has to finish this publish before it does anything else.
    if not holds_run_lock(conn):
        # Another run may have started since, and may be publishing right now.
        return block(LOCK_LOST)
    try:
        require_ancestors(catalog, targets)
    except PublishRejected as error:
        return block(f"publish rejected: {error}")

    crash_point("run.before_publishing_record")
    publishing = append_record(
        catalog,
        names,
        run_id=run_id,
        state=PUBLISHING,
        # Where the next run starts once this one is complete: past the checkpoint, and so past
        # everything that this run has put into quarantine.
        cursor=last_lsn,
        **found,
    )
    crash_point("run.after_publishing_record")
    closed = finish_publish(catalog, names, publishing)
    outcome = Outcome.PUBLISHED if closed["state"] == COMPLETE else Outcome.BLOCKED
    return RunResult(run_id, outcome, count, closed["reason"], tuple(rejected))
