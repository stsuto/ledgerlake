"""The lock that lets one run be active at a time, against a real Postgres."""

from __future__ import annotations

import pytest

from lake.applier.lock import AnotherRunIsActive, holds_run_lock, run_lock
from source.connection import RUN, SourceSettings, connect
from tests.support import SUPERUSER


def test_a_second_run_is_refused_until_the_first_has_ended(source: SourceSettings) -> None:
    with run_lock(source) as first:
        with pytest.raises(AnotherRunIsActive), run_lock(source):
            pass
        # The refused one took nothing away from the first.
        assert holds_run_lock(first)
    with run_lock(source) as second:
        assert holds_run_lock(second)


def test_the_lock_outlives_a_transaction_of_its_connection(source: SourceSettings) -> None:
    # The checkpoint is a transaction on this connection, and one that C5 stops is rolled back.
    with run_lock(source) as conn:
        with conn.transaction(force_rollback=True):
            conn.execute("SELECT 1")
        assert holds_run_lock(conn)


def test_a_dropped_connection_loses_the_lock(source: SourceSettings) -> None:
    with run_lock(source) as conn:
        with connect(source, SUPERUSER, autocommit=True) as admin:
            # With a timeout, the function returns only once the session has ended.
            ended = admin.execute(
                "SELECT pg_terminate_backend(%s, 10000)", (conn.info.backend_pid,)
            ).fetchone()
        assert ended == (True,)

        assert not holds_run_lock(conn)
        with run_lock(source) as another:
            assert holds_run_lock(another)
            assert not holds_run_lock(conn)


def test_a_connection_that_never_took_the_lock_does_not_hold_it(source: SourceSettings) -> None:
    # A live connection proves nothing by itself: another session may have the lock.
    with run_lock(source), connect(source, RUN, autocommit=True) as other:
        assert not holds_run_lock(other)
