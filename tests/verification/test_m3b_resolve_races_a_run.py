"""Milestone 3b: `ledgerlake resolve` and `ledgerlake run`, started at the same moment.

SPEC.md, "Blocked runs and quarantine": `resolve` "holds the run's advisory lock while it looks and
writes, so no run can move the cursor in between. If a run is active, it refuses." What a person is
told must then be true: "source transaction N is resolved; the next run moves it to quarantine."

The builder's test holds the lock itself and calls `resolve` (`test_resolve_refuses_while_the_cursor_
can_move`). Here nobody holds anything beforehand: a real `run()` and a real `resolve()` start
together from two threads, each with its own connections, on a source transaction that is sound
and waiting, so that the run would publish it. Whoever is first, exactly one of two things is true
afterwards: the transaction is resolved and never reaches silver, or `resolve` refused and silver
has it. Never both, and never neither.

Nothing waits for a race to pass: both threads are released together, and the assertions hold for
every order in which the two can reach the lock.

That test alone would not notice a `resolve` without the lock: `resolve` is quick, and in twenty
tries it never wrote after the run had read the resolutions. So the second test puts a real
`resolve()` into a real run at each of its named steps, where the order is certain: the run holds
the lock, `resolve` has to refuse, and the transaction is published.
"""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor

import pytest
from pyiceberg.catalog import Catalog

from lake.applier import publish as publish_module
from lake.applier import run as run_module
from lake.applier.lock import AnotherRunIsActive
from lake.applier.resolve import ResolveRefused, resolutions, resolve
from lake.applier.run import Outcome, RunResult, run
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, new_lake
from tests.integration.recorded_source import RecordedSource, new_recorded_source
from tests.support import SourceDatabases
from tests.verification.m3b_support import (
    counted_quarantine,
    describe,
    entry_of,
    events_of,
    plain_entries,
    run_once,
    silver_entry_ids,
)

TIMEOUT_SECONDS = 120

# Every named step of a run, in order.
STEPS = [
    "run.after_checkpoint",
    "run.after_quarantine",
    "run.before_publishing_record",
    "run.after_publishing_record",
    "publish.after_accounts",
    "publish.after_journal_entries",
    "publish.after_journal_lines",
]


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


def test_resolve_and_a_run_started_together_leave_the_transaction_in_one_place(
    lake_stack: StackSettings, catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    source_tx = plain_entries(rows)[4]
    entry_id = entry_of(rows, source_tx)["id"]
    together = threading.Barrier(2, timeout=TIMEOUT_SECONDS)

    def the_run() -> RunResult | AnotherRunIsActive:
        own_catalog = connect_catalog(lake_stack.lake)
        together.wait()
        try:
            return run(own_catalog, names, recorded.settings, checkpoint_timeout_seconds=5)
        except AnotherRunIsActive as refused:
            return refused

    def the_resolve() -> Exception | None:
        own_catalog = connect_catalog(lake_stack.lake)
        together.wait()
        try:
            resolve(own_catalog, names, recorded.settings, source_tx, "at the same moment as a run")
        except (AnotherRunIsActive, ResolveRefused) as refused:
            return refused
        return None

    with ThreadPoolExecutor(max_workers=2) as threads:
        running, resolving = threads.submit(the_run), threads.submit(the_resolve)
        ran = running.result(timeout=TIMEOUT_SECONDS)
        refused = resolving.result(timeout=TIMEOUT_SECONDS)

    resolved = refused is None
    print(f"run: {ran if isinstance(ran, Exception) else ran.outcome.value}; resolve: {refused or 'done'}")
    # The run either was refused at the door or published. It has no reason to be blocked.
    if isinstance(ran, RunResult):
        assert ran.outcome is Outcome.PUBLISHED, describe(ran)
    else:
        # Refused because `resolve` had the lock, so `resolve` went through.
        assert resolved
    assert (len(resolutions(catalog, names)) == 1) == resolved

    # Whatever happened, the next run publishes, and then the transaction is in exactly one place.
    after = run_once(recorded)
    assert after.outcome is Outcome.PUBLISHED, describe(after)
    in_silver = entry_id in silver_entry_ids(catalog, names)
    in_quarantine = [row for row in counted_quarantine(catalog, names) if row["source_tx_id"] == source_tx]
    assert in_silver != resolved, (
        f"resolve {'went through' if resolved else 'refused'}, and the entry is "
        f"{'in' if in_silver else 'not in'} silver"
    )
    assert len(in_quarantine) == (events_of(rows, source_tx) if resolved else 0)
    assert {row["rejected_by"] for row in in_quarantine} <= {"resolve"}
    # A person who was refused can try again, and is told the truth then too.
    if not resolved:
        with pytest.raises(ResolveRefused, match="not waiting to be applied"):
            resolve(catalog, names, recorded.settings, source_tx, "after the run")


@pytest.mark.parametrize("step", STEPS)
def test_resolve_in_the_middle_of_a_run_is_refused_at_every_step(
    lake_stack: StackSettings, catalog: Catalog, names: LakeNames, recorded: RecordedSource, step: str
) -> None:
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    source_tx = plain_entries(rows)[4]
    attempts: list[Exception | None] = []

    def resolve_now(name: str) -> None:
        """Called by the run, in its own thread, when it reaches a named step. `resolve` gets
        connections of its own, as the command of a second person would."""
        if name != step:
            return
        try:
            resolve(connect_catalog(lake_stack.lake), names, recorded.settings, source_tx, f"at {name}")
        except (AnotherRunIsActive, ResolveRefused) as refused:
            attempts.append(refused)
        else:
            attempts.append(None)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(run_module, "crash_point", resolve_now)
        patch.setattr(publish_module, "crash_point", resolve_now)
        result = run_once(recorded)

    assert result.outcome is Outcome.PUBLISHED, describe(result)
    assert len(attempts) == 1, f"the run never got to {step}"
    assert isinstance(attempts[0], AnotherRunIsActive), (
        f"a run was at {step} and held the lock, and `resolve` "
        f"{'went through' if attempts[0] is None else f'was refused for another reason: {attempts[0]}'}"
    )
    # The person was told that nothing was done, and nothing was.
    assert resolutions(catalog, names) == {}
    assert entry_of(rows, source_tx)["id"] in silver_entry_ids(catalog, names)
    assert counted_quarantine(catalog, names) == []
