"""A lake of its own for one test, in the running stack, and what a test needs to look at it."""

from __future__ import annotations

import uuid
from typing import Any

from pyiceberg.catalog import Catalog

from lake.setup import create_tables
from lake.tables import BRONZE_EVENTS, LakeNames, arrow_table


def new_lake(catalog: Catalog) -> LakeNames:
    names = LakeNames(suffix=f"_test_{uuid.uuid4().hex[:8]}")
    create_tables(catalog, names)
    return names


def fill_bronze(catalog: Catalog, names: LakeNames, rows: list[dict[str, Any]]) -> None:
    """Put rows into a test's own bronze table, so that a run can be tested without Kafka. The
    real `bronze.cdc_events` is written by the bronze writer only."""
    assert names.suffix
    catalog.load_table(names.bronze_events).append(arrow_table(BRONZE_EVENTS, rows))


def main_snapshots(catalog: Catalog, names: LakeNames) -> dict[str, int]:
    snapshots = {name: catalog.load_table(name).current_snapshot() for name in names.silver}
    return {name: snapshot.snapshot_id for name, snapshot in snapshots.items() if snapshot is not None}


def published(catalog: Catalog, table: str) -> list[dict[str, Any]]:
    """The rows a reader of `main` sees, in the order of their primary key."""
    rows: list[dict[str, Any]] = catalog.load_table(table).scan().to_arrow().to_pylist()
    return sorted(rows, key=lambda row: row["id"])
