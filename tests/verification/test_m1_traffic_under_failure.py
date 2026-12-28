"""Verifier, milestone 1: the seeder's connections really overlap, survive the loss of one, and
do not deadlock with a checkpoint's table locks."""

from __future__ import annotations

import time
import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from source.connection import APP, RUN, SourceSettings, connect
from source.seeder.traffic import plan_traffic, run_traffic
from tests import ledger_checks
from tests.ledger_checks import assert_ledger_is_sound
from tests.support import SUPERUSER

CONNECTIONS = 4
LOCK_PLATFORM_ACCOUNTS = "SELECT id FROM accounts WHERE merchant_id IS NULL ORDER BY id FOR UPDATE"
BLOCKED_SEEDER_SESSIONS = (
    "SELECT pid FROM pg_stat_activity "
    "WHERE datname = current_database() AND usename = 'ledger_app' AND wait_event_type = 'Lock'"
)


@pytest.fixture
def observer(source: SourceSettings) -> Iterator[psycopg.Connection]:
    with connect(source, SUPERUSER, autocommit=True) as conn:
        yield conn


def wait_for_blocked_sessions(observer: psycopg.Connection, wanted: int) -> list[int]:
    """The process ids of the seeder's sessions once `wanted` of them wait for a lock at the same
    moment. Ends on a state the server reports, or fails."""
    deadline = time.monotonic() + 30
    pids: list[int] = []
    while time.monotonic() < deadline:
        pids = [row[0] for row in observer.execute(BLOCKED_SEEDER_SESSIONS)]
        if len(pids) == wanted:
            return pids
    raise AssertionError(f"{len(pids)} seeder sessions were blocked at once, expected {wanted}")


def test_all_connections_are_inside_a_transaction_at_the_same_time(
    source: SourceSettings, observer: psycopg.Connection
) -> None:
    # Every posting needs a platform account. While the test holds those rows, each connection
    # stops in its first posting, so all four are seen in a transaction at once. Connections that
    # ran one after another would never be.
    plan = plan_traffic(21, connections=CONNECTIONS, operations_per_connection=20, merchants=3)
    with connect(source, SUPERUSER) as holder, ThreadPoolExecutor(max_workers=1) as pool:
        holder.execute(LOCK_PLATFORM_ACCOUNTS)
        traffic = pool.submit(run_traffic, source, plan)
        try:
            pids = wait_for_blocked_sessions(observer, CONNECTIONS)
        finally:
            holder.rollback()
        assert len(set(pids)) == CONNECTIONS
        report = traffic.result(timeout=60)
    assert all(posted > 0 for posted in report.posted_per_connection)
    assert_ledger_is_sound(observer)


def test_a_connection_killed_in_mid_transaction_leaves_nothing_partial(
    source: SourceSettings, observer: psycopg.Connection
) -> None:
    plan = plan_traffic(22, connections=CONNECTIONS, operations_per_connection=60, merchants=3)
    with connect(source, SUPERUSER) as holder, ThreadPoolExecutor(max_workers=1) as pool:
        holder.execute(LOCK_PLATFORM_ACCOUNTS)
        traffic = pool.submit(run_traffic, source, plan)
        try:
            victim = wait_for_blocked_sessions(observer, CONNECTIONS)[0]
            observer.execute("SELECT pg_terminate_backend(%s)", (victim,))
        finally:
            holder.rollback()
        with pytest.raises(psycopg.OperationalError):
            traffic.result(timeout=60)
    assert_ledger_is_sound(observer)

    # The same plan again writes what the lost connection did not, and nothing twice.
    run_traffic(source, plan)
    planned = {op.entry_id for ops in plan for op in ops if op.kind in ("CAPTURE", "SETTLEMENT")}
    written = observer.execute(
        "SELECT id FROM journal_entries WHERE entry_type IN ('CAPTURE', 'SETTLEMENT')"
    ).fetchall()
    assert len(written) == len(planned)
    assert {row[0] for row in written} == planned
    assert_ledger_is_sound(observer)


def test_checkpoints_during_traffic_neither_deadlock_nor_see_half_an_entry(source: SourceSettings) -> None:
    # SPEC.md, "Seeder": the shared order entry, lines, counters is what rules out a deadlock
    # between a writer and the checkpoint. This takes the checkpoint's locks as ledger_run.
    plan = plan_traffic(23, connections=CONNECTIONS, operations_per_connection=150, merchants=3)
    checkpoints = 0
    with ThreadPoolExecutor(max_workers=1) as pool, connect(source, RUN) as conn:
        traffic = pool.submit(run_traffic, source, plan)
        while not traffic.done():
            conn.execute("LOCK TABLE journal_entries, journal_lines, accounts IN SHARE MODE")
            assert_ledger_is_sound(conn)
            conn.execute(
                "INSERT INTO source_checkpoints (id, line_count, totals, balances, created_at) "
                "SELECT %s, count(*), '{}', '{}', now() FROM journal_lines",
                (uuid.uuid4(),),
            )
            conn.commit()
            checkpoints += 1
        report = traffic.result()
    assert checkpoints > 0
    with connect(source, APP) as conn:
        assert ledger_checks.rows(conn, "SELECT count(*) FROM journal_entries") == [(report.posted,)]
