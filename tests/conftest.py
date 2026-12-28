from __future__ import annotations

from collections.abc import Iterator

import pytest

from lake.settings import StackSettings
from source.connection import SourceSettings
from tests.compose_stack import running_stack
from tests.support import SourceDatabases, postgres_container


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
