"""Milestone 3a: "tests kill the run after each publish commit and before the `complete` record, and
the next run ends with no duplicate and no missing row".

On the real pipeline, with `ledgerlake run` in a process of its own that ends itself at a crash
point. `os._exit` runs no cleanup, so this is what a kill leaves."""

from __future__ import annotations

import itertools
import os
import subprocess
import sys
import time

import pytest
from pyiceberg.catalog import Catalog

from lake import crashpoints
from lake.applier.lock import RUN_LOCK
from lake.applier.run_records import record_targets, records, unfinished_publishes
from lake.catalog import connect_catalog
from lake.settings import REPO_ROOT, StackSettings
from lake.tables import LakeNames
from source.connection import RUN, connect
from source.seeder.traffic import plan_traffic, run_traffic
from tests.integration.lakes import main_snapshots
from tests.integration.pipeline import assert_silver_equals_source

NAMES = LakeNames()
# A new seed for every plan. The same seed gives the same business keys, and the source refuses
# those the second time: a test that is repeated on one stack would then write nothing.
SEEDS = itertools.count(1000)


def ledgerlake_run(settings: StackSettings, crash_point: str | None = None) -> int:
    crash = {crashpoints.VARIABLE: crash_point} if crash_point else {}
    result = subprocess.run(
        [sys.executable, "-m", "lake.cli", "run"],
        cwd=REPO_ROOT,
        env={**os.environ, **settings.env, **crash},
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    print(result.stdout, result.stderr)  # shown by pytest if the test fails
    return result.returncode


def wait_until_the_lock_is_free(settings: StackSettings) -> None:
    """Postgres ends the dead run's session a moment after its connection closed. Wait until the
    server reports that; a next run that came sooner would rightly be refused."""
    deadline = time.monotonic() + 30
    with connect(settings.source, RUN, autocommit=True) as conn:
        while conn.execute(
            "SELECT FROM pg_locks WHERE locktype = 'advisory' AND objid = %s", (RUN_LOCK,)
        ).fetchall():
            assert time.monotonic() < deadline, "the dead run's lock was not released"
            time.sleep(0.05)


def write_traffic(settings: StackSettings) -> None:
    report = run_traffic(settings.source, plan_traffic(next(SEEDS), operations_per_connection=5, merchants=2))
    assert report.posted


def moved_tables(catalog: Catalog, before: dict[str, int]) -> list[str]:
    now = main_snapshots(catalog, NAMES)
    return [name for name in NAMES.silver if now[name] != before[name]]


@pytest.mark.parametrize(
    ("crash_point", "moved", "publishing"),
    [
        ("run.after_checkpoint", 0, False),
        ("run.before_publishing_record", 0, False),
        ("run.after_publishing_record", 0, True),
        ("publish.after_accounts", 1, True),
        ("publish.after_journal_entries", 2, True),
        ("publish.after_journal_lines", 3, True),  # everything moved, no `complete` record
    ],
)
def test_the_run_after_a_killed_one_loses_and_repeats_nothing(
    lake_stack: StackSettings, crash_point: str, moved: int, publishing: bool
) -> None:
    catalog = connect_catalog(lake_stack.lake)
    write_traffic(lake_stack)
    before, records_before = main_snapshots(catalog, NAMES), len(records(catalog, NAMES))

    assert ledgerlake_run(lake_stack, crash_point) == crashpoints.EXIT_CODE

    # It died where the test means it to: this many tables had moved, and this was written down.
    assert moved_tables(catalog, before) == list(NAMES.silver[:moved])
    left = unfinished_publishes(catalog, NAMES)
    assert len(left) == len(records(catalog, NAMES)) - records_before == int(publishing)

    # More changes arrive before anyone runs again.
    write_traffic(lake_stack)
    wait_until_the_lock_is_free(lake_stack)
    assert ledgerlake_run(lake_stack) == 0

    # Row for row, so a repeated row and a missing one both show.
    assert_silver_equals_source(lake_stack, catalog)
    assert unfinished_publishes(catalog, NAMES) == []
    new = [(row["run_id"], row["state"]) for row in records(catalog, NAMES)[records_before:]]
    recovered = [(row["run_id"], state) for row in left for state in ("publishing", "complete")]
    assert new[: len(recovered)] == recovered
    assert [state for _, state in new[len(recovered) :]] == ["publishing", "complete"]
    assert main_snapshots(catalog, NAMES) == record_targets(NAMES, records(catalog, NAMES)[-1])


def test_a_recovery_that_is_killed_is_recovered_too(lake_stack: StackSettings) -> None:
    catalog = connect_catalog(lake_stack.lake)
    write_traffic(lake_stack)
    before = main_snapshots(catalog, NAMES)
    for crash_point, moved in (("publish.after_accounts", 1), ("publish.after_journal_entries", 2)):
        assert ledgerlake_run(lake_stack, crash_point) == crashpoints.EXIT_CODE
        assert moved_tables(catalog, before) == list(NAMES.silver[:moved])
        wait_until_the_lock_is_free(lake_stack)
    # Still the first run's publish: the second one died before it had written anything of its own.
    assert len(unfinished_publishes(catalog, NAMES)) == 1

    assert ledgerlake_run(lake_stack) == 0
    assert_silver_equals_source(lake_stack, catalog)
    assert unfinished_publishes(catalog, NAMES) == []
