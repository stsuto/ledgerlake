from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path
from unittest import mock

import pytest

from lake.audit import incident
from lake.settings import StackSettings
from source.connection import SourceSettings
from tests.compose_stack import running_stack
from tests.support import SourceDatabases, postgres_container


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Mark every test of the two compose-backed layers, and every other test that uses the stack,
    wherever it is. CI runs `-m stack` in one job and the rest in another, so no test is left out."""
    for item in items:
        layer = item.nodeid.startswith(("tests/integration/", "tests/scenarios/"))
        if layer or {"lake_stack", "fault_stack"} & set(getattr(item, "fixturenames", ())):
            item.add_marker("stack")


@pytest.fixture(autouse=True)
def incidents_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Where runs in the test's own process write their incident reports. Not in the project: a
    person looks there for reports of their own runs."""
    directory = tmp_path / "incidents"
    monkeypatch.setattr(incident, "INCIDENTS_DIR", directory)
    return directory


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
    # The environment stays set for the whole session: `run` finds the source database through it,
    # and must find this stack's and never the developer's.
    with running_stack() as settings, mock.patch.dict(os.environ, settings.env):
        yield settings


@pytest.fixture(scope="session")
def fault_stack() -> Iterator[StackSettings]:
    """A second stack, for the tests that put a source transaction into quarantine. That cannot be
    undone, and most tests on `lake_stack` compare silver with the source row for row. It is not in
    the environment, so a test has to pass its settings on."""
    with running_stack("faults") as settings:
        yield settings
