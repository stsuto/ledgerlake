"""Milestone 3a, the verifier's evidence rows: "two runs started at once" and "the run after a
rejected publish publishes".

The builder's tests start the second run from inside the first one's audit, in one process, and
drop the first run's connection from there. Here every run is `ledgerlake run` in a process of its
own, on the real pipeline, and the runs really are active at the same time.

A run is held at a known place by something that happens in production. A writer whose
transaction is open keeps the checkpoint waiting for its table locks, and a stopped bronze writer
keeps a run waiting for its checkpoint. Every wait below is for a state that Postgres or a process
reports, and has a deadline.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

import psycopg
import pytest

from lake import stack
from lake.applier.lock import RUN_LOCK
from lake.applier.run_records import record_targets, records, unfinished_publishes
from lake.catalog import connect_catalog
from lake.settings import REPO_ROOT, StackSettings
from lake.tables import LakeNames
from source.connection import APP, RUN, connect
from source.seeder import entries
from source.seeder.posting import Outcome, load_platform_accounts, write_entry
from tests.integration.lakes import main_snapshots
from tests.integration.pipeline import assert_silver_equals_source

NAMES = LakeNames()
TIMEOUT_SECONDS = 180.0
WRITER = "bronze-writer"
# How many `ledgerlake run` processes are started at the same moment.
RUNS = 4


@dataclass
class RunProcess:
    process: subprocess.Popen[bytes]
    log: Path

    def output(self) -> str:
        return self.log.read_text(encoding="utf-8", errors="replace")

    def is_running(self) -> bool:
        return self.process.poll() is None

    def exit_code(self) -> int:
        """Wait for the process to end by itself."""
        try:
            return self.process.wait(timeout=TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            pytest.fail(f"the run did not end in {TIMEOUT_SECONDS} s:\n{self.output()}")


@pytest.fixture
def start_run(lake_stack: StackSettings, tmp_path: Path) -> Iterator[Callable[[], RunProcess]]:
    """Starts `ledgerlake run` in a process of its own. Whatever a failed test leaves running is
    killed at the end, so that it does not hold the lock for the tests after it."""
    started: list[RunProcess] = []

    def start() -> RunProcess:
        log = tmp_path / f"run-{len(started)}.log"
        with log.open("wb") as output:
            process = subprocess.Popen(
                [sys.executable, "-m", "lake.cli", "run"],
                cwd=REPO_ROOT,
                env={**os.environ, **lake_stack.env, "PYTHONUNBUFFERED": "1"},
                stdout=output,
                stderr=subprocess.STDOUT,
            )
        started.append(RunProcess(process, log))
        return started[-1]

    try:
        yield start
    finally:
        for run in started:
            if run.is_running():
                run.process.kill()
                run.process.wait(timeout=TIMEOUT_SECONDS)


@pytest.fixture
def observer(lake_stack: StackSettings) -> Iterator[psycopg.Connection]:
    with connect(lake_stack.source, lake_stack.source.superuser, autocommit=True) as conn:
        yield conn


def number(observer: psycopg.Connection, query: str) -> int:
    row = observer.execute(query.encode()).fetchone()
    assert row is not None
    return int(row[0])


def checkpoints(observer: psycopg.Connection) -> int:
    return number(observer, "SELECT count(*) FROM source_checkpoints")


def runs_waiting_for_a_table_lock(observer: psycopg.Connection) -> int:
    """Sessions of the run's role that Postgres reports as waiting for a lock: runs that have got
    as far as their checkpoint and are held there by an open writer."""
    return number(
        observer,
        f"SELECT count(*) FROM pg_stat_activity WHERE usename = '{RUN}' "
        "AND datname = current_database() AND wait_event_type = 'Lock'",
    )


def sessions_with_the_run_lock(observer: psycopg.Connection) -> int:
    return number(
        observer,
        f"SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND granted AND objid = {RUN_LOCK}",
    )


def drop_the_connection_of_the_run(observer: psycopg.Connection) -> None:
    """End the one session of the run's role, as a restart of Postgres or a broken network would.
    With a timeout, the function returns only once the session has ended."""
    ended = observer.execute(
        "SELECT pg_terminate_backend(pid, 10000) FROM pg_stat_activity "
        "WHERE usename = %s AND datname = current_database()",
        (RUN,),
    ).fetchall()
    assert ended == [(True,)]
    assert sessions_with_the_run_lock(observer) == 0


def wait_until_no_run_is_active(observer: psycopg.Connection) -> None:
    """Postgres ends the session of a run a moment after its process has gone. A run started in
    that moment would rightly be refused, so the tests start theirs when the lock is free."""
    wait_for(lambda: sessions_with_the_run_lock(observer) == 0, "the lock of an earlier run is free", [])


def wait_for(state: Callable[[], bool], what: str, runs: list[RunProcess]) -> None:
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while not state():
        if time.monotonic() > deadline:
            outputs = "\n---\n".join(run.output() for run in runs)
            pytest.fail(f"not reached in {TIMEOUT_SECONDS} s: {what}\n{outputs}")
        time.sleep(0.05)


@contextmanager
def a_writer_with_an_open_transaction(settings: StackSettings) -> Iterator[psycopg.Connection]:
    """Steps 1 to 5 of the seeder's write protocol, without the commit. Until the caller commits,
    a checkpoint waits for this writer."""
    with connect(settings.source, APP) as writer:
        eur = load_platform_accounts(writer)["EUR"]
        assert write_entry(writer, entries.settlement(uuid.uuid4(), eur, 100)) is Outcome.POSTED
        yield writer


def new_records(settings: StackSettings, before: int) -> list[tuple[str, str]]:
    rows = records(connect_catalog(settings.lake), NAMES)[before:]
    return [(row["run_id"], row["state"]) for row in rows]


@pytest.mark.parametrize("attempt", range(3))
def test_of_several_runs_started_at_once_one_runs_and_the_others_are_refused(
    lake_stack: StackSettings,
    start_run: Callable[[], RunProcess],
    observer: psycopg.Connection,
    attempt: int,
) -> None:
    catalog = connect_catalog(lake_stack.lake)
    wait_until_no_run_is_active(observer)
    main_before = main_snapshots(catalog, NAMES)
    records_before = len(records(catalog, NAMES))
    checkpoints_before = checkpoints(observer)

    with a_writer_with_an_open_transaction(lake_stack) as writer:
        runs = [start_run() for _ in range(RUNS)]

        def one_is_left_and_it_waits_for_the_writer() -> bool:
            waiting = runs_waiting_for_a_table_lock(observer)
            # At once, and not after the deadline: two runs at their checkpoints is the failure.
            assert waiting <= 1, f"{waiting} runs are active at the same time"
            assert any(run.is_running() for run in runs), "every run ended; none was let in"
            return waiting == 1 and sum(run.is_running() for run in runs) == 1

        wait_for(one_is_left_and_it_waits_for_the_writer, "one run active, the others ended", runs)
        assert sessions_with_the_run_lock(observer) == 1

        refused = [run for run in runs if not run.is_running()]
        for run in refused:
            assert run.process.returncode == 1, run.output()
            assert "run refused: another run is active" in run.output()
            assert "Traceback" not in run.output()
        # They changed nothing, and the run that was let in has not got past its locks.
        assert new_records(lake_stack, records_before) == []
        assert main_snapshots(catalog, NAMES) == main_before
        assert checkpoints(observer) == checkpoints_before
        writer.commit()

    [active] = [run for run in runs if run not in refused]
    assert active.exit_code() == 0, active.output()
    assert "published" in active.output()
    # One run did all the work, once: its checkpoint, its two records, and every row of the source.
    assert checkpoints(observer) == checkpoints_before + 1
    [(first, publishing), (second, complete)] = new_records(lake_stack, records_before)
    assert (publishing, complete, first) == ("publishing", "complete", second)
    assert_silver_equals_source(lake_stack, catalog)


def test_a_run_that_lost_its_lock_does_not_publish_while_another_run_is_active(
    lake_stack: StackSettings, start_run: Callable[[], RunProcess], observer: psycopg.Connection
) -> None:
    """What the lock check before a publish is for. The first run's connection to Postgres drops
    while it waits for its checkpoint, so its lock is free and a second run takes it. The first
    run then gets everything it waited for, and passes its audit. It must not publish: the second
    run read its cursor before, and would apply the same rows again."""
    catalog = connect_catalog(lake_stack.lake)
    wait_until_no_run_is_active(observer)
    main_before = main_snapshots(catalog, NAMES)
    records_before = len(records(catalog, NAMES))
    checkpoints_before = checkpoints(observer)

    stack.compose(lake_stack, "--profile", "capture", "stop", WRITER)
    try:
        first = start_run()
        # Its checkpoint is committed, and bronze does not get it: the run waits.
        wait_for(lambda: checkpoints(observer) == checkpoints_before + 1, "the checkpoint", [first])
        drop_the_connection_of_the_run(observer)

        with a_writer_with_an_open_transaction(lake_stack) as writer:
            second = start_run()
            # The second run has the lock, has read its cursor, and is held at its checkpoint.
            wait_for(lambda: runs_waiting_for_a_table_lock(observer) == 1, "the second run", [second])
            assert sessions_with_the_run_lock(observer) == 1
            assert first.is_running(), first.output()

            stack.compose(lake_stack, "--profile", "capture", "start", WRITER)
            assert first.exit_code() == 1, first.output()
            assert "blocked" in first.output()
            assert "lock was lost" in first.output()
            assert "Traceback" not in first.output()
            assert main_snapshots(catalog, NAMES) == main_before
            [(_, state)] = new_records(lake_stack, records_before)
            assert state == "blocked"
            assert second.is_running(), second.output()
            writer.commit()

        assert second.exit_code() == 0, second.output()
    finally:
        stack.compose(lake_stack, "--profile", "capture", "start", WRITER)

    assert_silver_equals_source(lake_stack, catalog)
    assert unfinished_publishes(catalog, NAMES) == []
    assert [state for _, state in new_records(lake_stack, records_before)] == [
        "blocked",
        "publishing",
        "complete",
    ]

    # And the run after it, which the criterion names: it drops the branches the blocked run left.
    wait_until_no_run_is_active(observer)
    third = start_run()
    assert third.exit_code() == 0, third.output()
    assert_silver_equals_source(lake_stack, catalog)
    newest = records(catalog, NAMES)[-1]
    assert main_snapshots(catalog, NAMES) == record_targets(NAMES, newest)
    assert set(catalog.load_table(NAMES.silver_lines).metadata.refs) == {"main", f"audit_{newest['run_id']}"}


def test_a_run_whose_connection_drops_before_its_checkpoint_changes_nothing(
    lake_stack: StackSettings, start_run: Callable[[], RunProcess], observer: psycopg.Connection
) -> None:
    """The lock can also be lost before the one place where a run asks for it again. The run is
    held at its checkpoint's table locks when its connection drops. However it ends, it may not
    have published, written a checkpoint or left a record, and the next run must publish."""
    catalog = connect_catalog(lake_stack.lake)
    wait_until_no_run_is_active(observer)
    main_before = main_snapshots(catalog, NAMES)
    records_before = len(records(catalog, NAMES))
    checkpoints_before = checkpoints(observer)

    with a_writer_with_an_open_transaction(lake_stack) as writer:
        run = start_run()
        wait_for(lambda: runs_waiting_for_a_table_lock(observer) == 1, "the run at its locks", [run])
        drop_the_connection_of_the_run(observer)
        assert run.exit_code() != 0, run.output()
        assert "published" not in run.output()
        assert new_records(lake_stack, records_before) == []
        assert main_snapshots(catalog, NAMES) == main_before
        assert checkpoints(observer) == checkpoints_before
        writer.commit()

    wait_until_no_run_is_active(observer)
    following = start_run()
    assert following.exit_code() == 0, following.output()
    assert_silver_equals_source(lake_stack, catalog)
    assert unfinished_publishes(catalog, NAMES) == []
