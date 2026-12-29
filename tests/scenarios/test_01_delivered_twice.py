"""Scenario 1 of SPEC.md: events delivered twice. A script produces again the messages that are
already in the topics, once before the run that applies them and once after it.
Expected: bronze holds every copy; silver holds one row."""

from __future__ import annotations

from collections import Counter
from typing import Any

from pyiceberg.catalog import Catalog

from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from lake.topics import TOPICS
from source.seeder.redelivery import redeliver
from tests.integration.lakes import main_snapshots
from tests.integration.pipeline import (
    assert_silver_equals_source,
    ledgerlake,
    wait_until_bronze_has_every_message,
    wait_until_in_bronze,
    write_sentinel,
)
from tests.scenarios.faults import write_traffic

NAMES = LakeNames()


def copies_in_bronze(catalog: Catalog) -> Counter[tuple[Any, ...]]:
    """How often bronze has each message, by what Debezium sent and not by its offset."""
    fields = ("topic", "op", "lsn", "key", "before", "after")
    rows = catalog.load_table(NAMES.bronze_events).scan(selected_fields=fields).to_arrow().to_pylist()
    return Counter(tuple(row[field] for field in fields) for row in rows)


def test_events_delivered_twice_are_applied_once(lake_stack: StackSettings) -> None:
    catalog = connect_catalog(lake_stack.lake)
    write_traffic(lake_stack)
    wait_until_in_bronze(catalog, write_sentinel(lake_stack))
    wait_until_bronze_has_every_message(lake_stack, catalog)
    once = copies_in_bronze(catalog)

    # Before the run that applies them.
    redeliver(lake_stack.lake.kafka_bootstrap, TOPICS)
    wait_until_bronze_has_every_message(lake_stack, catalog)
    twice = copies_in_bronze(catalog)
    assert {message: twice[message] for message in once} == {message: 2 * n for message, n in once.items()}

    assert "published" in ledgerlake(lake_stack, "run")
    assert_silver_equals_source(lake_stack, catalog)
    snapshots = main_snapshots(catalog, NAMES)

    # And after it. The next run has only its own checkpoint to apply, and moves no table.
    redeliver(lake_stack.lake.kafka_bootstrap, TOPICS)
    wait_until_bronze_has_every_message(lake_stack, catalog)
    again = copies_in_bronze(catalog)
    assert all(again[message] == 2 * twice[message] for message in once)

    assert "published, 1 source transactions" in ledgerlake(lake_stack, "run")
    assert main_snapshots(catalog, NAMES) == snapshots
    assert_silver_equals_source(lake_stack, catalog)
