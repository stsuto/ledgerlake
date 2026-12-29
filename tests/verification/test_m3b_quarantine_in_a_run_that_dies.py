"""Milestone 3b: "the run after a quarantine publishes, with S1 and S2 accounting for the
quarantined set", when the run that quarantined has died on its way.

ADR-0014: the rows of `quarantine.rejected_events` count once their run is `complete`. A run writes
them before its branches, so it can die with the rows written at every later step. The builder's
test kills the run right after the write (`run.after_quarantine`). Here it dies at each step after
that. From the `publishing` record on, the next run finishes the dead run's publish, and the dead
run becomes `complete` without ever having ended: its quarantine has to count then, once, or S1
blocks every later run for good.

The run that dies has one malformed source transaction (C1) and one that a person resolved. It
"dies" by an exception at a named crash point, which leaves the lake as a kill would: nothing after
the crash point has run, and the connection that held the lock is closed.

On a lake of the test's own, fed with the recorded change stream.
"""

from __future__ import annotations

import json

import pytest
from pyiceberg.catalog import Catalog

from lake.applier import publish as publish_module
from lake.applier import run as run_module
from lake.applier.resolve import ResolveRefused, resolve
from lake.applier.run import Outcome
from lake.applier.run_records import COMPLETE, PUBLISHING, records, unfinished_publishes
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, main_snapshots, new_lake
from tests.integration.recorded_source import RecordedSource, new_recorded_source
from tests.support import SourceDatabases
from tests.verification.m3b_support import (
    change_recorded_image,
    counted_quarantine,
    describe,
    entry_of,
    events_of,
    plain_entries,
    run_once,
    silver_entry_ids,
)

# (crash point, tables that have moved when the run dies, whether a `publishing` record is left)
STEPS = [
    ("run.before_publishing_record", 0, False),
    ("run.after_publishing_record", 0, True),
    ("publish.after_accounts", 1, True),
    ("publish.after_journal_entries", 2, True),
    ("publish.after_journal_lines", 3, True),
]


class Killed(Exception):
    pass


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


def run_that_dies(recorded: RecordedSource, crash_point: str) -> None:
    def die(name: str) -> None:
        if name == crash_point:
            raise Killed(name)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(run_module, "crash_point", die)
        patch.setattr(publish_module, "crash_point", die)
        with pytest.raises(Killed):
            run_once(recorded)


@pytest.mark.parametrize(("crash_point", "moved", "publishing"), STEPS, ids=[step[0] for step in STEPS])
def test_the_quarantine_of_a_run_that_died_counts_once_and_the_next_run_publishes(
    catalog: Catalog,
    names: LakeNames,
    recorded: RecordedSource,
    crash_point: str,
    moved: int,
    publishing: bool,
) -> None:
    rows = bronze_rows()
    malformed, cleared = plain_entries(rows)[2], plain_entries(rows)[6]
    change_recorded_image(rows, malformed, "journal_entries", entry_type="CHARGEBACK")
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    resolve(catalog, names, recorded.settings, cleared, "cleared before the run that dies")
    before = main_snapshots(catalog, names)

    run_that_dies(recorded, crash_point)

    # What the dead run left: its rows in quarantine, which do not count yet, and maybe a publish.
    now = main_snapshots(catalog, names)
    assert [name for name in names.silver if now[name] != before[name]] == list(names.silver[:moved])
    left = unfinished_publishes(catalog, names)
    assert [record["state"] for record in left] == ([PUBLISHING] if publishing else [])
    assert counted_quarantine(catalog, names) == []
    if publishing:
        # `resolve` must wait: the open publish may hold the transaction.
        with pytest.raises(ResolveRefused, match="a run died while it published"):
            resolve(catalog, names, recorded.settings, plain_entries(rows)[8], "while a publish is open")

    result = run_once(recorded)

    assert result.outcome is Outcome.PUBLISHED, describe(result)
    assert unfinished_publishes(catalog, names) == []
    history = records(catalog, names)
    complete = [record for record in history if record["state"] == COMPLETE]
    # With a `publishing` record the dead run is completed by the next one, and that one then
    # applies only its own checkpoint. Without, the next run does everything again.
    assert len(complete) == (2 if publishing else 1)
    quarantining = complete[0]
    assert sorted(json.loads(quarantining["quarantined_source_txs"])) == sorted([malformed, cleared])
    assert [json.loads(record["quarantined_source_txs"]) for record in complete[1:]] == [[]] * (
        len(complete) - 1
    )
    # Each of the two source transactions counts once, however many runs wrote it down.
    counted = counted_quarantine(catalog, names)
    assert {row["run_id"] for row in counted} == {quarantining["run_id"]}
    assert sorted((row["source_tx_id"], row["rejected_by"]) for row in counted) == sorted(
        [(malformed, "C1")] * events_of(rows, malformed) + [(cleared, "resolve")] * events_of(rows, cleared)
    )
    # Silver has every entry of the source but the two, once.
    everything = {json.loads(row["after"])["id"] for row in rows if row["source_table"] == "journal_entries"}
    in_quarantine = {entry_of(rows, malformed)["id"], entry_of(rows, cleared)["id"]}
    assert silver_entry_ids(catalog, names) == everything - in_quarantine
    newest = history[-1]
    assert newest["state"] == COMPLETE
    assert json.loads(newest["check_results"])["S1"] == []
    assert json.loads(newest["check_results"])["S2"] == []
    assert json.loads(newest["degraded_accounts"]) == json.loads(quarantining["degraded_accounts"]) != []

    # And the run after that, which reads all of it from what earlier runs have left.
    later = run_once(recorded)
    assert later.outcome is Outcome.PUBLISHED, describe(later)
    assert json.loads(records(catalog, names)[-1]["degraded_accounts"]) == json.loads(
        quarantining["degraded_accounts"]
    )
