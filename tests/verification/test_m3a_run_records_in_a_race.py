"""Milestone 3a: "run records have `seq`", and a publish is closed exactly once, when two
processes write to `ops.audit_runs` at the same moment.

The builder's test closes a publish twice, one call after the other, so the second call sees the
record of the first. Two runs that have both lost sight of each other do not take turns: each
loads the table, looks, and appends. What then keeps `seq` unique and the publish closed once is
that the catalog rejects the commit of the one that looked at the older table (SPEC.md,
"Publishing", step 4; ADR-0010).

Each test lets a second writer in at exactly that moment: after the first has loaded the table
and before it appends. On a lake of the test's own.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from contextlib import contextmanager
from unittest import mock

import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.table import Table

from lake.applier.run_records import (
    BLOCKED,
    COMPLETE,
    PUBLISHING,
    append_record,
    close_publish,
    latest_cursor,
    records,
    unfinished_publishes,
)
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from tests.integration.lakes import new_lake


@pytest.fixture
def catalog(lake_stack: StackSettings) -> Catalog:
    return connect_catalog(lake_stack.lake)


@pytest.fixture
def names(catalog: Catalog) -> LakeNames:
    return new_lake(catalog)


@contextmanager
def another_writer_gets_in_after_the_load(
    catalog: Catalog, names: LakeNames, other: Callable[[], object]
) -> Iterator[None]:
    """The next time the run records are loaded through `catalog`, `other` runs right after the
    load: the caller then holds the table as it was before `other` wrote."""
    load_table = catalog.load_table
    done: list[str] = []

    def load(name: str) -> Table:
        table = load_table(name)
        if name == names.audit_runs and not done:
            done.append(name)
            other()
        return table

    with mock.patch.object(catalog, "load_table", side_effect=load):
        yield
    assert done, "the run records were never loaded"


def states(catalog: Catalog, names: LakeNames) -> list[tuple[int, str, str]]:
    return [(row["seq"], row["run_id"], row["state"]) for row in records(catalog, names)]


def test_two_runs_that_append_at_the_same_moment_never_share_a_seq(
    catalog: Catalog, names: LakeNames
) -> None:
    append_record(catalog, names, run_id="first", state=BLOCKED, cursor=0, reason="some reason")

    def other() -> None:
        append_record(catalog, names, run_id="quick", state=BLOCKED, cursor=0, reason="got in between")

    with (
        another_writer_gets_in_after_the_load(catalog, names, other),
        pytest.raises(CommitFailedException),
    ):
        append_record(catalog, names, run_id="slow", state=BLOCKED, cursor=0, reason="looked too early")

    assert states(catalog, names) == [(1, "first", BLOCKED), (2, "quick", BLOCKED)]


def test_two_runs_that_close_one_publish_at_the_same_moment_close_it_once(
    catalog: Catalog, names: LakeNames
) -> None:
    """A run that lost its lock in the middle of its publish, and the run that recovers that
    publish. Both find it open. A second `complete` record, or a `blocked` one after the
    `complete`, must not get into the table."""
    publishing = append_record(catalog, names, run_id="run", state=PUBLISHING, cursor=100)

    def other() -> None:
        close_publish(catalog, names, publishing, COMPLETE)

    with (
        another_writer_gets_in_after_the_load(catalog, names, other),
        pytest.raises(CommitFailedException),
    ):
        close_publish(catalog, names, publishing, COMPLETE)

    assert states(catalog, names) == [(1, "run", PUBLISHING), (2, "run", COMPLETE)]
    assert unfinished_publishes(catalog, names) == []
    assert latest_cursor(catalog, names) == 100
    # Whoever comes after the race is told how it ended, and writes nothing.
    assert close_publish(catalog, names, publishing, BLOCKED, reason="too late")["state"] == COMPLETE
    assert len(records(catalog, names)) == 2
