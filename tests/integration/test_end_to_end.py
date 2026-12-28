"""Milestone 2: "entries, lines and accounts flow from `dev seed` to all three published silver
tables". Through the real commands, as a person would run them."""

from __future__ import annotations

import os
import subprocess
import sys

import pytest

from lake.applier.run_records import records, unfinished_publishes
from lake.catalog import connect_catalog
from lake.query import connect_lake, query
from lake.settings import REPO_ROOT, StackSettings
from lake.tables import LakeNames
from tests.integration.lakes import new_lake, published
from tests.integration.pipeline import (
    assert_silver_equals_source,
    source_rows,
    wait_until_in_bronze,
    write_sentinel,
)


def ledgerlake(settings: StackSettings, *args: str) -> str:
    """Run `ledgerlake <args>` in a process of its own, against the test stack."""
    result = subprocess.run(
        [sys.executable, "-m", "lake.cli", *args],
        cwd=REPO_ROOT,
        env={**os.environ, **settings.env},
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


def test_traffic_in_postgres_appears_in_published_silver(lake_stack: StackSettings) -> None:
    catalog = connect_catalog(lake_stack.lake)
    names = LakeNames()

    # Twice: the second round updates accounts that silver already has.
    for seed in ("1", "2"):
        before = len(published(catalog, names.silver_entries))
        ledgerlake(lake_stack, "dev", "seed", "--seed", seed, "--operations", "15")
        wait_until_in_bronze(catalog, write_sentinel(lake_stack))
        # Nothing is published until a run says so.
        assert len(published(catalog, names.silver_entries)) == before

        assert "published" in ledgerlake(lake_stack, "run")

        assert len(published(catalog, names.silver_entries)) > before
        assert_silver_equals_source(lake_stack, catalog)

    assert {row["state"] for row in records(catalog, names)} == {"publishing", "complete"}
    assert unfinished_publishes(catalog, names) == []
    assert "nothing to apply" in ledgerlake(lake_stack, "run")


def test_duckdb_reads_the_published_tables_through_the_catalog(lake_stack: StackSettings) -> None:
    catalog = connect_catalog(lake_stack.lake)
    wait_until_in_bronze(catalog, write_sentinel(lake_stack))
    ledgerlake(lake_stack, "run")
    with connect_lake(lake_stack.lake) as conn:
        rows = conn.execute("SELECT id, balance_minor FROM silver.accounts ORDER BY id").fetchall()
    assert rows == [(row["id"], row["balance_minor"]) for row in source_rows(lake_stack, "accounts")]


def test_a_table_that_never_had_a_row_gets_an_explanation(lake_stack: StackSettings) -> None:
    # DuckDB's own words are "Invalid Avro file block count or size". When a new version can read
    # such a table, this test fails and the explanation can go.
    names = new_lake(connect_catalog(lake_stack.lake))
    with (
        connect_lake(lake_stack.lake) as conn,
        pytest.raises(SystemExit, match="cannot read an Iceberg table that never had a row"),
    ):
        query(conn, f"SELECT count(*) FROM {names.silver_lines}")
