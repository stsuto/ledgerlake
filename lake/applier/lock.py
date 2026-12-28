"""One run at a time: a Postgres advisory lock in the source database.

The lock belongs to a session. Postgres releases it when the connection ends, also when the
process was killed, so a dead run never has to be cleaned up. The other side of that: a run whose
connection drops has lost the lock without being told, and another run may have started. That is
why a run asks again before it publishes.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import psycopg

from source.connection import RUN, SourceSettings, connect

# Any fixed number. An advisory lock has no meaning to Postgres; every run just uses the same one.
RUN_LOCK = 3101


class AnotherRunIsActive(Exception):
    """The lock is taken. This run has done nothing."""


@contextmanager
def run_lock(source: SourceSettings) -> Iterator[psycopg.Connection]:
    """Hold the lock for the length of the `with` block, on the connection it gives out."""
    # Autocommit, so that no transaction stays open for the length of a run.
    with connect(source, RUN, autocommit=True) as conn:
        # `try`: refuse at once. A run that waited would work on the state of before its wait.
        row = conn.execute("SELECT pg_try_advisory_lock(%s)", (RUN_LOCK,)).fetchone()
        if row != (True,):
            raise AnotherRunIsActive("another run is active; nothing was done")
        yield conn


def holds_run_lock(conn: psycopg.Connection) -> bool:
    """Whether this very session still has the lock."""
    try:
        row = conn.execute(
            "SELECT EXISTS (SELECT FROM pg_locks WHERE locktype = 'advisory' AND granted "
            "AND pid = pg_backend_pid() AND classid = 0 AND objid = %s AND objsubid = 1)",
            (RUN_LOCK,),
        ).fetchone()
    except psycopg.OperationalError:
        return False  # the connection is gone, and the lock with it
    return row == (True,)
