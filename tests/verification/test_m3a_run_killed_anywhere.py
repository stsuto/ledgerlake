"""Milestone 3a, the verifier's evidence row: "the run killed at every publish step".

The builder's tests end the run at six named crash points, each between two steps. Here the run
is `ledgerlake run` in a process of its own and is killed from outside, the moment the source or
the catalog shows that it has reached a step. The kill therefore lands wherever the process is
just then: in the middle of a commit to the catalog, between two commits, or after the last one.

What must hold is the same wherever it lands: the next run exits with zero, silver has every row
of the source exactly once, and no publish is left open.

Every wait is for a state that Postgres, the catalog or the process reports, and has a deadline.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path

import psycopg
import pytest
from pyiceberg.catalog import Catalog

from lake.applier.lock import RUN_LOCK
from lake.applier.run_records import record_targets, records, unfinished_publishes
from lake.catalog import connect_catalog
from lake.settings import REPO_ROOT, StackSettings
from lake.tables import LakeNames
from source.connection import connect
from source.seeder.traffic import plan_traffic, run_traffic
from tests.integration.lakes import main_snapshots
from tests.integration.pipeline import assert_silver_equals_source

NAMES = LakeNames()
TIMEOUT_SECONDS = 180.0
# A different plan of traffic for every kill of the session, also when a test is repeated.
SEEDS = iter(range(3_000_000, 4_000_000))

STEPS = [
    "its checkpoint is committed",
    "its first branch exists",
    "its last branch exists",
    "its `publishing` record is written",
    "accounts has moved",
    "journal_entries has moved",
    "journal_lines has moved",
]


def write_traffic(settings: StackSettings) -> None:
    report = run_traffic(settings.source, plan_traffic(next(SEEDS), operations_per_connection=5, merchants=2))
    assert report.posted


def start_run(settings: StackSettings, log: Path) -> subprocess.Popen[bytes]:
    with log.open("wb") as output:
        return subprocess.Popen(
            [sys.executable, "-m", "lake.cli", "run"],
            cwd=REPO_ROOT,
            env={**os.environ, **settings.env, "PYTHONUNBUFFERED": "1"},
            stdout=output,
            stderr=subprocess.STDOUT,
        )


def text(log: Path) -> str:
    return log.read_text(encoding="utf-8", errors="replace")


def number(observer: psycopg.Connection, query: str) -> int:
    row = observer.execute(query.encode()).fetchone()
    assert row is not None
    return int(row[0])


def checkpoints(observer: psycopg.Connection) -> int:
    return number(observer, "SELECT count(*) FROM source_checkpoints")


def wait_until_the_lock_is_free(observer: psycopg.Connection) -> None:
    """Postgres ends the session of a dead run a moment after its process has gone. A run that
    came sooner would rightly be refused."""
    deadline = time.monotonic() + TIMEOUT_SECONDS
    held = f"SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = {RUN_LOCK}"
    while number(observer, held):
        assert time.monotonic() < deadline, "the lock of the killed run was not released"
        time.sleep(0.05)


def audit_branches(catalog: Catalog, table: str) -> set[str]:
    return {ref for ref in catalog.load_table(table).metadata.refs if ref.startswith("audit_")}


def main_of(catalog: Catalog, table: str) -> int:
    snapshot = catalog.load_table(table).current_snapshot()
    assert snapshot is not None
    return snapshot.snapshot_id


@pytest.mark.parametrize("step", STEPS)
def test_a_run_killed_from_outside_at_any_step_costs_the_next_run_nothing(
    lake_stack: StackSettings, tmp_path: Path, step: str
) -> None:
    catalog = connect_catalog(lake_stack.lake)
    accounts, entries, lines = NAMES.silver
    with connect(lake_stack.source, lake_stack.source.superuser, autocommit=True) as observer:
        wait_until_the_lock_is_free(observer)
        write_traffic(lake_stack)
        main_before = main_snapshots(catalog, NAMES)
        records_before = len(records(catalog, NAMES))
        checkpoints_before = checkpoints(observer)
        # The branches of the run before this one. The run that is killed drops them first.
        old_first, old_last = audit_branches(catalog, accounts), audit_branches(catalog, lines)

        reached: dict[str, Callable[[], bool]] = {
            STEPS[0]: lambda: checkpoints(observer) > checkpoints_before,
            STEPS[1]: lambda: bool(audit_branches(catalog, accounts) - old_first),
            STEPS[2]: lambda: bool(audit_branches(catalog, lines) - old_last),
            STEPS[3]: lambda: len(records(catalog, NAMES)) > records_before,
            STEPS[4]: lambda: main_of(catalog, accounts) != main_before[accounts],
            STEPS[5]: lambda: main_of(catalog, entries) != main_before[entries],
            STEPS[6]: lambda: main_of(catalog, lines) != main_before[lines],
        }

        log = tmp_path / "killed.log"
        run = start_run(lake_stack, log)
        try:
            deadline = time.monotonic() + TIMEOUT_SECONDS
            # No pause between two looks: the kill should come as soon after the step as it can.
            while not reached[step]() and run.poll() is None:
                assert time.monotonic() < deadline, f"the run never got there:\n{text(log)}"
            # A run that is quicker than the test's look has ended by itself. Nothing was killed
            # then, and what follows must hold all the same.
            ended_by_itself = run.poll() is not None
        finally:
            run.kill()
            run.wait(timeout=TIMEOUT_SECONDS)
        if ended_by_itself:
            assert run.returncode == 0, text(log)
            assert "published" in text(log)

        now = main_snapshots(catalog, NAMES)
        moved = [name for name in NAMES.silver if now[name] != main_before[name]]
        left = unfinished_publishes(catalog, NAMES)
        print(f"killed when {step}: exit code {run.returncode}, moved {moved}, open publishes {len(left)}")
        # Wherever it died: the tables moved in publishing order, and never without a record.
        assert moved == list(NAMES.silver[: len(moved)])
        assert not moved or len(records(catalog, NAMES)) > records_before
        assert len(left) <= 1

        # More changes arrive before anyone runs again.
        write_traffic(lake_stack)
        wait_until_the_lock_is_free(observer)
        after = start_run(lake_stack, tmp_path / "after.log")
        assert after.wait(timeout=TIMEOUT_SECONDS) == 0, text(tmp_path / "after.log")

    # Row for row, so a repeated row and a missing one both show.
    assert_silver_equals_source(lake_stack, catalog)
    assert unfinished_publishes(catalog, NAMES) == []
    newest = records(catalog, NAMES)[-1]
    assert newest["state"] == "complete"
    assert main_snapshots(catalog, NAMES) == record_targets(NAMES, newest)
