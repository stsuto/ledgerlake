from __future__ import annotations

from collections.abc import Iterator

import pytest

from source.connection import SourceSettings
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
