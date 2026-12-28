"""`dev up` a second time, after a stop, and with a slot that does not exist."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from lake import stack
from lake.applier.run import Outcome, run
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from source.connection import APP, connect
from source.schema.setup import SlotMissing
from source.seeder.traffic import plan_traffic, run_traffic
from tests.integration.pipeline import assert_silver_equals_source, wait_until_in_bronze, write_sentinel
from tests.support import SUPERUSER

SERVICES = {"source-db", "kafka", "silo", "catalog-db", "lakekeeper", "debezium", "bronze-writer"}


def slots(settings: StackSettings) -> list[tuple[Any, ...]]:
    with connect(settings.source, SUPERUSER) as conn:
        return conn.execute("SELECT slot_name FROM pg_replication_slots").fetchall()


def platform_accounts(settings: StackSettings) -> list[tuple[Any, ...]]:
    with connect(settings.source, APP) as conn:
        return conn.execute("SELECT id, code FROM accounts WHERE merchant_id IS NULL ORDER BY id").fetchall()


def running_services(settings: StackSettings) -> set[str]:
    return set(
        stack.compose(settings, "--profile", "capture", "ps", "--services", "--status", "running").split()
    )


def test_dev_up_continues_after_a_stop(lake_stack: StackSettings) -> None:
    catalog = connect_catalog(lake_stack.lake)
    platform = platform_accounts(lake_stack)
    assert len(platform) == 12

    # Written while nothing captures: Postgres keeps it for the slot.
    stack.compose(lake_stack, "--profile", "capture", "stop", "debezium", "bronze-writer")
    run_traffic(lake_stack.source, plan_traffic(3, operations_per_connection=5, merchants=2))
    stack.compose(lake_stack, "--profile", "capture", "stop")
    stack.up(lake_stack)

    assert running_services(lake_stack) >= {
        "source-db",
        "kafka",
        "silo",
        "lakekeeper",
        "debezium",
        "bronze-writer",
    }
    assert slots(lake_stack) == [("ledgerlake",)]
    assert platform_accounts(lake_stack) == platform
    wait_until_in_bronze(catalog, write_sentinel(lake_stack))
    assert run(catalog, LakeNames()).outcome is Outcome.PUBLISHED
    assert_silver_equals_source(lake_stack, catalog)


def test_dev_up_does_not_start_debezium_without_its_slot(
    lake_stack: StackSettings, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    stack.compose(lake_stack, "--profile", "capture", "stop", "debezium")
    config = stack.DEBEZIUM_CONFIG.read_text(encoding="utf-8")
    renamed = tmp_path / "application.properties"
    renamed.write_text(config.replace("slot.name=ledgerlake", "slot.name=other"), encoding="utf-8")
    with monkeypatch.context() as patch:
        patch.setattr(stack, "DEBEZIUM_CONFIG", renamed)
        with pytest.raises(SlotMissing, match="slot other does not exist"):
            stack.up(lake_stack)

    assert "debezium" not in running_services(lake_stack)
    assert slots(lake_stack) == [("ledgerlake",)]  # nobody created the missing one

    stack.up(lake_stack)  # leave the shared stack as the other tests expect it
    assert "debezium" in running_services(lake_stack)
