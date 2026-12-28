"""Make a concurrency test deterministic: learn that a session is waiting for a lock.

A test starts a second writer in a thread and must know that it has reached its lock wait
before it lets the first writer continue. Postgres reports that state in pg_stat_activity,
and this module waits for it. This is how Postgres's own isolation tester sequences its
sessions.

It is not a sleep that hopes a race has passed: the loop ends on an observed state of the
server, and a test that never reaches the state fails with a timeout instead of passing.
"""

from __future__ import annotations

import time

import psycopg

TIMEOUT_SECONDS = 30.0


def wait_until_blocked(observer: psycopg.Connection, backend_pid: int) -> None:
    """Return once the session `backend_pid` is waiting for a lock. `observer` is any other
    connection in autocommit mode."""
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        row = observer.execute(
            "SELECT wait_event_type FROM pg_stat_activity WHERE pid = %s", (backend_pid,)
        ).fetchone()
        if row is not None and row[0] == "Lock":
            return
        time.sleep(0.01)
    raise TimeoutError(f"session {backend_pid} did not start waiting for a lock in {TIMEOUT_SECONDS} s")
