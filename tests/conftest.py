from __future__ import annotations

from collections.abc import Iterator

import pytest

from lake.settings import StackSettings
from source.connection import SourceSettings
from tests.compose_stack import running_stack
from tests.support import SourceDatabases, postgres_container


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Mark every test of the two compose-backed layers, and every other test that uses the stack,
    wherever it is. CI runs `-m stack` in one job and the rest in another, so no test is left out."""
    for item in items:
        layer = item.nodeid.startswith(("tests/integration/", "tests/scenarios/"))
        if layer or "lake_stack" in getattr(item, "fixturenames", ()):
            item.add_marker("stack")


@pytest.fixture(scope="session")
def databases() -> Iterator[SourceDatabases]:
    """One Postgres container for the session. Started only if a test asks for it."""
    with postgres_container() as source_databases:
        yield source_databases


@pytest.fixture
def source(databases: SourceDatabases) -> SourceSettings:
    """A fresh source database for one test."""
    return databases.new()


@pytest.fixture(scope="session")
def lake_stack() -> Iterator[StackSettings]:
    """The whole compose stack, once for the session: starting it takes about a minute. Tests that
    need tables of their own create a lake with a suffix (`LakeNames`) or topics of their own."""
    with running_stack() as settings:
        yield settings
