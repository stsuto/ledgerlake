"""An interrupted publish is finished by the next run, whatever step it was stopped at. Each test
sets up the state that a dead run leaves, on a lake of its own."""

from __future__ import annotations

from typing import Any

import pytest
from pyiceberg.catalog import Catalog

from lake.applier.branches import write_branches
from lake.applier.publish import PublishRejected, finish_publish, move_tables, recover
from lake.applier.run_records import (
    BLOCKED,
    COMPLETE,
    PUBLISHING,
    Record,
    append_record,
    close_publish,
    latest_cursor,
    record_targets,
    records,
    unfinished_publishes,
)
from lake.audit.gate import CheckResult
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from tests.fixtures.recording import NOW
from tests.integration.lakes import main_snapshots, new_lake
from tests.integration.test_publish import entry_ids, one_entry


@pytest.fixture
def catalog(lake_stack: StackSettings) -> Catalog:
    return connect_catalog(lake_stack.lake)


@pytest.fixture
def names(catalog: Catalog) -> LakeNames:
    return new_lake(catalog)


def start_publish(catalog: Catalog, names: LakeNames, run_id: str, number: int, cursor: int) -> Record:
    """A run that has written its branches and its `publishing` record, and moved nothing yet."""
    targets = write_branches(catalog, names, run_id, one_entry(number))
    return append_record(
        catalog,
        names,
        run_id=run_id,
        state=PUBLISHING,
        cursor=cursor,
        targets=targets,
        checks=[CheckResult("I1", [])],
        checkpoint_id=f"checkpoint-{number}",
        checkpoint_committed_at=NOW,
    )


def states(catalog: Catalog, names: LakeNames) -> list[tuple[str, str]]:
    return [(row["run_id"], row["state"]) for row in records(catalog, names)]


def without(record: Record, *columns: str) -> dict[str, Any]:
    return {name: value for name, value in record.items() if name not in columns}


@pytest.mark.parametrize("moved", [0, 1, 2, 3])
def test_a_publish_that_stopped_after_any_table_is_finished(
    catalog: Catalog, names: LakeNames, moved: int
) -> None:
    publishing = start_publish(catalog, names, "dead", 1, cursor=100)
    targets = record_targets(names, publishing)
    move_tables(catalog, dict(list(targets.items())[:moved]))

    recover(catalog, names)

    assert main_snapshots(catalog, names) == targets
    assert entry_ids(catalog, names) == ["entry-1"]
    first, second = records(catalog, names)
    assert (second["seq"], second["state"]) == (2, COMPLETE)
    # The record says the same as the one before it: the cursor, the checkpoint, the checks.
    assert without(second, "seq", "state", "recorded_at") == without(first, "seq", "state", "recorded_at")
    assert latest_cursor(catalog, names) == 100

    assert recover(catalog, names) == []  # there is nothing left to do
    assert len(records(catalog, names)) == 2


def test_only_a_publish_that_nobody_closed_is_unfinished(catalog: Catalog, names: LakeNames) -> None:
    assert unfinished_publishes(catalog, names) == []
    open_publish = start_publish(catalog, names, "dead", 1, cursor=100)
    # Another run lost its lock and says so after the record of the run that took over.
    append_record(catalog, names, run_id="late", state=BLOCKED, cursor=0, reason="the lock was lost")

    assert [row["seq"] for row in unfinished_publishes(catalog, names)] == [open_publish["seq"]]
    recover(catalog, names)
    assert states(catalog, names)[-1] == ("dead", COMPLETE)
    assert unfinished_publishes(catalog, names) == []


def test_a_run_that_was_overtaken_does_not_move_the_cursor_back(catalog: Catalog, names: LakeNames) -> None:
    # The first run loses its lock right after its last table. The next run finishes the publish
    # and publishes more. Then the first one wakes up.
    slow = start_publish(catalog, names, "slow", 1, cursor=100)
    move_tables(catalog, record_targets(names, slow))
    recover(catalog, names)
    finish_publish(catalog, names, start_publish(catalog, names, "next", 2, cursor=200))
    before = main_snapshots(catalog, names)

    closed = finish_publish(catalog, names, slow)

    # Its rows are published, so it may say so, but it writes nothing.
    assert (closed["run_id"], closed["state"]) == ("slow", COMPLETE)
    assert latest_cursor(catalog, names) == 200
    assert main_snapshots(catalog, names) == before
    assert len(records(catalog, names)) == 4


def test_a_publish_that_cannot_move_its_first_table_is_closed_as_blocked(
    catalog: Catalog, names: LakeNames
) -> None:
    done = start_publish(catalog, names, "done", 1, cursor=100)
    start_publish(catalog, names, "stale", 2, cursor=150)
    finish_publish(catalog, names, done)
    before = main_snapshots(catalog, names)

    [closed] = recover(catalog, names)

    assert (closed["run_id"], closed["state"]) == ("stale", BLOCKED)
    assert "not an ancestor" in closed["reason"]
    # It did not get to its own cursor, so its record does not claim it.
    assert (closed["cursor_lsn"], latest_cursor(catalog, names)) == (100, 100)
    assert main_snapshots(catalog, names) == before
    assert unfinished_publishes(catalog, names) == []


def test_a_publish_that_cannot_be_finished_stops_every_later_run(catalog: Catalog, names: LakeNames) -> None:
    other = write_branches(catalog, names, "other", one_entry(1))
    dead = start_publish(catalog, names, "dead", 2, cursor=100)
    targets = record_targets(names, dead)
    # Accounts moved for one run and lines for another. The lock prevents this.
    move_tables(catalog, {names.silver_accounts: targets[names.silver_accounts]})
    move_tables(catalog, {names.silver_lines: other[names.silver_lines]})

    for _ in range(2):
        with pytest.raises(PublishRejected, match="not an ancestor") as rejected:
            recover(catalog, names)
        assert rejected.value.published == [names.silver_accounts, names.silver_entries]
    assert states(catalog, names) == [("dead", PUBLISHING)]


def test_a_publish_is_closed_only_once(catalog: Catalog, names: LakeNames) -> None:
    publishing = start_publish(catalog, names, "run", 1, cursor=100)
    first = close_publish(catalog, names, publishing, COMPLETE)
    second = close_publish(catalog, names, publishing, BLOCKED, reason="too late")
    assert (first["seq"], second["seq"], second["state"]) == (2, 2, COMPLETE)
    assert states(catalog, names) == [("run", PUBLISHING), ("run", COMPLETE)]
