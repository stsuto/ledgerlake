"""Milestone 3a, the verifier's evidence row: "the run after a rejected publish publishes".

A run asks for its lock once, right before it publishes (ADR-0010: "There is a small gap between
the lock check and the first commit"). These tests put a whole second run into that gap, at the
two places where it matters: before the `publishing` record and after it. The second run is a real
`run()`, with its own lock, recovery, checkpoint and publish, not a row appended by the test.

The builder's tests cover the two halves apart: a stale publish as records and snapshots that the
test sets up (`test_recovery.py`), and a race as rows the test appends to `main` (`test_run.py`).
Neither shows the run that comes afterwards.

On a lake of the test's own, fed with the recorded change stream, as in
`tests/integration/test_run.py`.
"""

from __future__ import annotations

import json
from typing import Any

import pytest
from pyiceberg.catalog import Catalog

from lake.applier import run as run_module
from lake.applier.publish import finish_publish, require_ancestors
from lake.applier.run import Outcome, RunResult, run
from lake.applier.run_records import latest_cursor, record_targets, records, unfinished_publishes
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from source.connection import RUN, connect
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, main_snapshots, new_lake, published
from tests.integration.recorded_source import RecordedSource, new_recorded_source
from tests.support import SUPERUSER, SourceDatabases

Rows = list[dict[str, Any]]


@pytest.fixture
def catalog(lake_stack: StackSettings) -> Catalog:
    return connect_catalog(lake_stack.lake)


@pytest.fixture
def names(catalog: Catalog) -> LakeNames:
    return new_lake(catalog)


@pytest.fixture
def recorded(
    catalog: Catalog, names: LakeNames, databases: SourceDatabases, monkeypatch: pytest.MonkeyPatch
) -> RecordedSource:
    """An empty Postgres, and in every run of the test a checkpoint that arrives in bronze."""
    recorded = new_recorded_source(catalog, names, databases)
    monkeypatch.setattr(run_module, "take_checkpoint", recorded.take_checkpoint)
    return recorded


def run_once(recorded: RecordedSource) -> RunResult:
    return run(recorded.catalog, recorded.names, recorded.settings, checkpoint_timeout_seconds=1)


def drop_the_connection_of_the_run(recorded: RecordedSource) -> None:
    """The run in progress loses its session, and with it its lock, without being told."""
    with connect(recorded.settings, SUPERUSER, autocommit=True) as conn:
        ended = conn.execute(
            # With a timeout, the function returns only once the session has ended.
            "SELECT pg_terminate_backend(pid, 10000) FROM pg_stat_activity "
            "WHERE usename = %s AND datname = current_database()",
            (RUN,),
        ).fetchall()
    assert ended == [(True,)]


def states(catalog: Catalog, names: LakeNames) -> list[tuple[str, str]]:
    return [(row["run_id"], row["state"]) for row in records(catalog, names)]


def assert_silver_is_the_recording_once(catalog: Catalog, names: LakeNames, rows: Rows) -> None:
    """Every row of the recording, with its newest image, and no row twice."""
    for source_table, silver_table in (
        ("accounts", names.silver_accounts),
        ("journal_entries", names.silver_entries),
        ("journal_lines", names.silver_lines),
    ):
        changes = sorted((row for row in rows if row["source_table"] == source_table), key=lambda r: r["lsn"])
        expected = {image["id"]: image for image in (json.loads(row["after"]) for row in changes)}
        silver = published(catalog, silver_table)
        for row in silver:
            if "created_at" in row:
                row["created_at"] = row["created_at"].strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        assert silver == [expected[key] for key in sorted(expected)]


def test_a_run_overtaken_before_its_publishing_record_is_rejected_and_the_next_run_publishes(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    overtaking: list[RunResult] = []

    def checked_after_another_run_published(*args: Any) -> None:
        # Once only: the run that overtakes must do its own check undisturbed.
        monkeypatch.setattr(run_module, "require_ancestors", require_ancestors)
        drop_the_connection_of_the_run(recorded)
        overtaking.append(run_once(recorded))
        require_ancestors(*args)

    # The slow run has passed its audit and has just been told that it holds the lock.
    monkeypatch.setattr(run_module, "require_ancestors", checked_after_another_run_published)
    slow = run_once(recorded)

    [quick] = overtaking
    # The recording, the slow run's checkpoint and its own.
    assert (quick.outcome, quick.transactions) == (Outcome.PUBLISHED, 39)
    assert slow.outcome is Outcome.BLOCKED
    assert slow.reason is not None
    assert "publish rejected" in slow.reason
    assert "not an ancestor" in slow.reason
    assert states(catalog, names) == [
        (quick.run_id, "publishing"),
        (quick.run_id, "complete"),
        (slow.run_id, "blocked"),
    ]
    published_by_quick = records(catalog, names)[1]
    # The rejected run moved nothing and did not take the cursor back.
    assert main_snapshots(catalog, names) == record_targets(names, published_by_quick)
    assert latest_cursor(catalog, names) == published_by_quick["cursor_lsn"]
    assert_silver_is_the_recording_once(catalog, names, rows)

    # The run after the rejected publish: it has only its own checkpoint to apply, and it passes
    # every check, I8 included, so nothing is in silver twice.
    following = run_once(recorded)
    assert (following.outcome, following.transactions) == (Outcome.PUBLISHED, 1)
    assert unfinished_publishes(catalog, names) == []
    assert main_snapshots(catalog, names) == record_targets(names, published_by_quick)
    assert_silver_is_the_recording_once(catalog, names, rows)


def test_a_run_overtaken_after_its_publishing_record_is_finished_by_the_other_and_adds_nothing(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = bronze_rows()
    ends = sorted(row["lsn"] for row in rows if row["op"] == "END")
    middle = ends[18]
    first = [row for row in rows if row["lsn"] <= middle]
    second = [row for row in rows if row["lsn"] > middle]
    recorded.commit(first)
    fill_bronze(catalog, names, first)
    overtaking: list[RunResult] = []

    def published_after_another_run_took_over(*args: Any) -> Any:
        monkeypatch.setattr(run_module, "finish_publish", finish_publish)  # once only
        drop_the_connection_of_the_run(recorded)
        # More arrives, so the run that takes over also publishes rows of its own.
        recorded.commit(rows)
        fill_bronze(catalog, names, second)
        overtaking.append(run_once(recorded))
        return finish_publish(*args)

    # The slow run has written its `publishing` record and has moved no table yet.
    monkeypatch.setattr(run_module, "finish_publish", published_after_another_run_took_over)
    slow = run_once(recorded)

    [quick] = overtaking
    # The quick run first finished the slow one's publish, then applied the rest and its checkpoint.
    assert (quick.outcome, quick.transactions) == (Outcome.PUBLISHED, 18 + 1)
    # The slow run's rows are published, so it may say so. It wrote no record after the quick run's.
    assert (slow.outcome, slow.transactions) == (Outcome.PUBLISHED, 19 + 1)
    assert states(catalog, names) == [
        (slow.run_id, "publishing"),
        (slow.run_id, "complete"),
        (quick.run_id, "publishing"),
        (quick.run_id, "complete"),
    ]
    newest = records(catalog, names)[-1]
    assert latest_cursor(catalog, names) == newest["cursor_lsn"] > records(catalog, names)[1]["cursor_lsn"]
    assert main_snapshots(catalog, names) == record_targets(names, newest)
    assert_silver_is_the_recording_once(catalog, names, rows)

    following = run_once(recorded)
    assert (following.outcome, following.transactions) == (Outcome.PUBLISHED, 1)
    assert unfinished_publishes(catalog, names) == []
    assert_silver_is_the_recording_once(catalog, names, rows)
