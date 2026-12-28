"""Milestone 3a, second pass: a writer that never ends its transaction, and `ledgerlake run`.

SPEC.md, "Checkpoints": "A writer that stays open holds up the checkpoint, and every new writer
behind it, which is why the wait for the locks has a limit."

The builder's test for the limit calls `run()` in the test's own process. Without the limit that
call never returns, so the test does not fail: it hangs. Here the run is `ledgerlake run
--checkpoint-timeout` in a process of its own, on the real pipeline, and every wait has a
deadline. The test also watches the other side of the hold-up: a new writer, on other accounts,
that is stuck behind the waiting run and must get through as soon as the run gives up, while the
first writer is still open.

Sessions are sequenced by what Postgres reports about them, as in `tests/source/concurrency.py`.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psycopg
import pytest

from lake.applier.checkpoint import limit_lock_wait
from lake.applier.lock import RUN_LOCK
from lake.applier.run_records import records, unfinished_publishes
from lake.catalog import connect_catalog
from lake.settings import REPO_ROOT, StackSettings
from lake.tables import LakeNames
from source.connection import APP, RUN, SourceSettings, connect
from source.seeder import entries
from source.seeder.posting import Outcome, load_platform_accounts, post_entry, write_entry
from tests.integration.lakes import main_snapshots
from tests.integration.pipeline import assert_silver_equals_source
from tests.source.concurrency import wait_until_blocked

NAMES = LakeNames()
# What the run is given for `--checkpoint-timeout`. Long enough for the test to see the run wait
# and to put a second writer behind it, and short next to the deadlines below.
LOCK_WAIT_SECONDS = 5
DEADLINE_SECONDS = 120.0


def start_run(settings: StackSettings, log: Path, *args: str) -> subprocess.Popen[bytes]:
    with log.open("wb") as output:
        return subprocess.Popen(
            [sys.executable, "-m", "lake.cli", "run", *args],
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


def sessions_with_the_run_lock(observer: psycopg.Connection) -> int:
    return number(
        observer, f"SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = {RUN_LOCK}"
    )


def wait_until_no_run_is_active(observer: psycopg.Connection) -> None:
    deadline = time.monotonic() + DEADLINE_SECONDS
    while sessions_with_the_run_lock(observer):
        assert time.monotonic() < deadline, "the lock of an earlier run was not released"
        time.sleep(0.05)


def wait_until_the_run_waits_for_a_lock(
    observer: psycopg.Connection, run: subprocess.Popen[bytes], log: Path
) -> None:
    waiting = (
        f"SELECT count(*) FROM pg_stat_activity WHERE usename = '{RUN}' "
        "AND datname = current_database() AND wait_event_type = 'Lock'"
    )
    deadline = time.monotonic() + DEADLINE_SECONDS
    while not number(observer, waiting):
        assert run.poll() is None, f"the run ended before it was seen to wait:\n{text(log)}"
        assert time.monotonic() < deadline, f"the run never got to its locks:\n{text(log)}"
        time.sleep(0.02)


def test_a_run_gives_up_on_a_writer_that_stays_open_and_a_new_writer_goes_on(
    lake_stack: StackSettings, tmp_path: Path
) -> None:
    catalog = connect_catalog(lake_stack.lake)
    log = tmp_path / "run.log"
    with (
        connect(lake_stack.source, lake_stack.source.superuser, autocommit=True) as observer,
        connect(lake_stack.source, APP) as left_open,
        connect(lake_stack.source, APP) as new_writer,
    ):
        wait_until_no_run_is_active(observer)
        eur = load_platform_accounts(left_open)["EUR"]
        usd = load_platform_accounts(new_writer)["USD"]
        new_writer.commit()
        main_before = main_snapshots(catalog, NAMES)
        records_before = len(records(catalog, NAMES))
        checkpoints_before = number(observer, "SELECT count(*) FROM source_checkpoints")

        # Steps 1 to 5 of the write protocol, and then nothing: the session somebody forgot.
        assert write_entry(left_open, entries.settlement(uuid.uuid4(), eur, 100)) is Outcome.POSTED
        run = start_run(lake_stack, log, "--checkpoint-timeout", str(LOCK_WAIT_SECONDS))
        with ThreadPoolExecutor(max_workers=1) as pool:
            try:
                wait_until_the_run_waits_for_a_lock(observer, run, log)
                # A writer of other accounts shares no row with the forgotten one. It is held up
                # all the same, by the run's request for the table, which is ahead of it in line.
                posting = pool.submit(post_entry, new_writer, entries.settlement(uuid.uuid4(), usd, 5))
                wait_until_blocked(observer, new_writer.info.backend_pid)

                # The run gives up by itself. Without a limit it would wait for as long as the
                # forgotten session lives, and so would every writer.
                try:
                    exit_code = run.wait(timeout=DEADLINE_SECONDS)
                except subprocess.TimeoutExpired:
                    raise AssertionError(
                        f"the run still waits after {DEADLINE_SECONDS} s, with "
                        f"--checkpoint-timeout {LOCK_WAIT_SECONDS}:\n{text(log)}"
                    ) from None
                assert exit_code == 1, text(log)
                assert (
                    f"run failed: the ledger tables could not be locked after {LOCK_WAIT_SECONDS} s"
                    in text(log)
                )
                assert "Traceback" not in text(log)
                # The new writer gets through, although the forgotten session is still open.
                assert posting.result(timeout=DEADLINE_SECONDS) is Outcome.POSTED
                assert left_open.info.transaction_status is psycopg.pq.TransactionStatus.INTRANS
            except BaseException:
                # A failed test must not wait here for ever. Killing the run is not enough: its
                # session in Postgres stays in line for the table until the forgotten session
                # ends, and the new writer stays behind it.
                left_open.rollback()
                raise
            finally:
                if run.poll() is None:
                    run.kill()
                    run.wait(timeout=DEADLINE_SECONDS)

        # The run changed nothing, in the source or in the lake.
        assert number(observer, "SELECT count(*) FROM source_checkpoints") == checkpoints_before
        assert len(records(catalog, NAMES)) == records_before
        assert main_snapshots(catalog, NAMES) == main_before

        # When the forgotten session ends, the next run applies everything, its entry included.
        left_open.commit()
        wait_until_no_run_is_active(observer)
        following_log = tmp_path / "following.log"
        following = start_run(lake_stack, following_log)
        assert following.wait(timeout=DEADLINE_SECONDS * 2) == 0, text(following_log)

    assert_silver_equals_source(lake_stack, catalog)
    assert unfinished_publishes(catalog, NAMES) == []


@pytest.mark.parametrize("seconds", [0, -3])
def test_a_timeout_of_zero_or_less_does_not_switch_the_limit_off(
    source: SourceSettings, seconds: int
) -> None:
    """`ledgerlake run --checkpoint-timeout 0` is a sensible way to say "do not wait". To Postgres
    a `lock_timeout` of 0 means the opposite, no limit at all, and the source would be held up for
    as long as the forgotten session lives."""
    with connect(source, RUN, autocommit=True) as conn:
        limit_lock_wait(conn, seconds)
        assert conn.execute("SHOW lock_timeout").fetchone() == ("1s",)
