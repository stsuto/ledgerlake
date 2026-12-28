"""The replication slot: created before the first row, and never created again after one.

Milestone 2: "a test shows that `dev up` refuses to start Debezium when the configured slot does
not exist". The refusal is shown here against a real Postgres, and on the whole stack in
tests/integration/test_dev_up.py.
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from lake import stack
from lake.settings import ENV_EXAMPLE, StackSettings, load_stack_settings
from source.connection import APP, SourceSettings, connect
from source.schema import setup
from tests.source.sql_helpers import count
from tests.support import SUPERUSER, SourceDatabases


@pytest.fixture
def empty_source(databases: SourceDatabases) -> Iterator[SourceSettings]:
    """A database with the schema and no rows, as `dev up` has it in step 3."""
    settings = databases.new_empty()
    setup.apply_schema(settings)
    setup.create_publication(settings)
    yield settings
    # Slots belong to the cluster, which all tests share, and their number is limited.
    with connect(settings, SUPERUSER, autocommit=True) as conn:
        conn.execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots "
            "WHERE database = current_database()"
        )


def slots(settings: SourceSettings) -> list[tuple[Any, ...]]:
    with connect(settings, SUPERUSER) as conn:
        return conn.execute(
            "SELECT slot_name, plugin, restart_lsn FROM pg_replication_slots "
            "WHERE database = current_database()"
        ).fetchall()


def slot_config(tmp_path: Path, content: str) -> Path:
    path = tmp_path / "application.properties"
    path.write_text(content, encoding="utf-8")
    return path


@pytest.fixture
def compose_calls(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, ...]]:
    calls: list[tuple[str, ...]] = []

    def record(settings: StackSettings, *args: str) -> str:
        calls.append(args)
        return ""

    monkeypatch.setattr(stack, "compose", record)
    return calls


def stack_settings(source: SourceSettings) -> StackSettings:
    base = load_stack_settings(ENV_EXAMPLE)
    return StackSettings(base.env, source, base.lake, base.s3_endpoint, base.s3_user, base.s3_password)


def test_the_slot_is_created_once(empty_source: SourceSettings) -> None:
    setup.create_slot(empty_source)
    created = slots(empty_source)
    assert [(name, plugin) for name, plugin, _ in created] == [("ledgerlake", "pgoutput")]

    setup.create_slot(empty_source)

    assert slots(empty_source) == created  # the same slot at the same position


def test_a_lost_slot_is_not_created_again_once_there_are_rows(source: SourceSettings) -> None:
    # `source` has the twelve platform accounts and no slot: a new slot would never deliver them.
    with pytest.raises(setup.SlotMissing, match="already has rows"):
        setup.create_slot(source)
    assert slots(source) == []


def test_no_first_row_is_written_without_the_slot(empty_source: SourceSettings) -> None:
    with pytest.raises(setup.SlotMissing, match="does not exist"):
        stack.insert_first_rows(stack_settings(empty_source))
    with connect(empty_source, APP) as conn:
        assert count(conn, "accounts") == 0


def test_debezium_is_not_started_when_its_slot_does_not_exist(
    empty_source: SourceSettings, tmp_path: Path, compose_calls: list[tuple[str, ...]]
) -> None:
    # Our own slot exists. Debezium is configured with another name, and would create that slot.
    setup.create_slot(empty_source)
    config = slot_config(tmp_path, "debezium.source.slot.name=ledgerlaek\n")

    with pytest.raises(setup.SlotMissing, match="ledgerlaek does not exist"):
        stack.start_capture(stack_settings(empty_source), config)

    assert compose_calls == []


@pytest.mark.parametrize("content", ["", "debezium.source.slot.name=\n", "# debezium.source.slot.name=x\n"])
def test_a_configuration_without_a_slot_name_is_refused(tmp_path: Path, content: str) -> None:
    # Debezium would fall back to a slot named "debezium".
    with pytest.raises(setup.SlotMissing, match="exactly once"):
        stack.configured_slot(slot_config(tmp_path, content))


def test_a_slot_of_another_database_does_not_count(
    empty_source: SourceSettings, databases: SourceDatabases
) -> None:
    setup.create_slot(empty_source)
    with pytest.raises(setup.SlotMissing):
        setup.require_slot(databases.new_empty())


def test_debeziums_real_configuration_names_the_slot_that_setup_creates() -> None:
    assert stack.configured_slot(stack.DEBEZIUM_CONFIG) == setup.SLOT
