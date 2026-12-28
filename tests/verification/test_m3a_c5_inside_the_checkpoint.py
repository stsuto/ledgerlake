"""Milestone 3a: "a run writes a checkpoint, with C5 inside it".

The builder's tests change the schema first and take the checkpoint afterwards. They pass just as
well when C5 runs before the checkpoint's transaction begins, or before its locks are taken. What
"inside" is for only shows when the schema changes at the same time as the checkpoint is taken
(SPEC.md, "Checkpoints": "The locks keep the schema from changing until the checkpoint is
written").

Sessions are sequenced as in `tests/source/concurrency.py`: by waiting until Postgres reports
that a session is waiting for a lock.
"""

from __future__ import annotations

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from lake.applier.checkpoint import SchemaMismatch, take_checkpoint
from source.connection import OWNER, RUN, SourceSettings, connect
from tests.source.concurrency import wait_until_blocked
from tests.source.sql_helpers import count
from tests.support import SUPERUSER

BREAKING_CHANGE = "ALTER TABLE journal_lines ALTER COLUMN amount_minor TYPE numeric"


@pytest.fixture
def run_conn(source: SourceSettings) -> Iterator[psycopg.Connection]:
    with connect(source, RUN, autocommit=True) as conn:
        yield conn


@pytest.fixture
def observer(source: SourceSettings) -> Iterator[psycopg.Connection]:
    with connect(source, SUPERUSER, autocommit=True) as conn:
        yield conn


def test_a_schema_change_that_commits_while_the_checkpoint_waits_for_its_locks_fails_c5(
    source: SourceSettings, run_conn: psycopg.Connection, observer: psycopg.Connection
) -> None:
    """A migration is under way when the run starts its checkpoint. Until the migration commits,
    every other session sees the old schema. A C5 that looked before the locks were granted would
    pass, and the checkpoint would then be written on a schema that breaks the contract."""
    with connect(source, OWNER) as owner, ThreadPoolExecutor(max_workers=1) as pool:
        owner.execute(BREAKING_CHANGE.encode())  # not committed yet
        waiting = pool.submit(take_checkpoint, run_conn)
        wait_until_blocked(observer, run_conn.info.backend_pid)
        owner.commit()
        with pytest.raises(SchemaMismatch) as mismatch:
            waiting.result(timeout=30)

    assert [(row["table_name"], row["column_name"], row["found"]) for row in mismatch.value.offending] == [
        ("journal_lines", "amount_minor", "numeric NOT NULL")
    ]
    assert count(run_conn, "source_checkpoints") == 0


def test_a_schema_change_waits_until_the_checkpoint_is_written(
    source: SourceSettings, run_conn: psycopg.Connection, observer: psycopg.Connection
) -> None:
    """The other order: the checkpoint has passed C5 and holds its locks. The migration cannot
    get in between the check and the row; it waits for the checkpoint's commit."""
    with connect(source, OWNER, autocommit=True) as owner, ThreadPoolExecutor(max_workers=1) as pool:
        # The outer transaction keeps the checkpoint's locks until the test lets go.
        with run_conn.transaction():
            take_checkpoint(run_conn)
            migrating = pool.submit(owner.execute, BREAKING_CHANGE.encode())
            wait_until_blocked(observer, owner.info.backend_pid)
            # Still the schema that C5 looked at.
            assert observer.execute(
                "SELECT data_type FROM information_schema.columns "
                "WHERE table_name = 'journal_lines' AND column_name = 'amount_minor'"
            ).fetchone() == ("bigint",)
        migrating.result(timeout=30)

    assert count(run_conn, "source_checkpoints") == 1
    # The next checkpoint is the one that meets the change.
    with pytest.raises(SchemaMismatch):
        take_checkpoint(run_conn)
    assert count(run_conn, "source_checkpoints") == 1
