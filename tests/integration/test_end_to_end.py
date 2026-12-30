"""Milestone 2: "entries, lines and accounts flow from `dev seed` to all three published silver
tables". Through the real commands, as a person would run them."""

from __future__ import annotations

import json
from datetime import timedelta

import duckdb
import pytest

from lake import stack
from lake.applier.run_records import records, unfinished_publishes
from lake.catalog import connect_catalog
from lake.query import connect_lake, query
from lake.settings import StackSettings
from lake.tables import LakeNames
from source.connection import RUN, connect
from tests.integration.lakes import main_snapshots, new_lake, published
from tests.integration.pipeline import (
    ALL_PASSED,
    assert_silver_equals_source,
    ledgerlake,
    source_rows,
    wait_until_in_bronze,
    write_sentinel,
)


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


def test_a_run_right_after_traffic_waits_for_all_of_it(lake_stack: StackSettings) -> None:
    """No waiting in the test: the run's own checkpoint tells it when everything has arrived."""
    catalog = connect_catalog(lake_stack.lake)
    names = LakeNames()
    ledgerlake(lake_stack, "dev", "seed", "--seed", "5", "--operations", "15")

    assert "published" in ledgerlake(lake_stack, "run")

    assert_silver_equals_source(lake_stack, catalog)
    record = records(catalog, names)[-1]
    assert record["state"] == "complete"
    assert json.loads(record["check_results"]) == ALL_PASSED
    with connect(lake_stack.source, RUN) as conn:
        [newest] = conn.execute(
            "SELECT id::text, created_at FROM source_checkpoints ORDER BY created_at DESC LIMIT 1"
        ).fetchall()
    assert record["checkpoint_id"] == newest[0]
    # `created_at` is when the transaction began, and Debezium cuts the time of the commit to
    # whole milliseconds.
    assert record["checkpoint_committed_at"] >= newest[1] - timedelta(milliseconds=1)

    # Nothing happens in the source, and a run still has its own checkpoint to publish. The three
    # tables keep their snapshots.
    before = main_snapshots(catalog, names)
    assert "published, 1 source transactions" in ledgerlake(lake_stack, "run")
    assert main_snapshots(catalog, names) == before
    idle = records(catalog, names)[-1]
    assert (idle["state"], idle["seq"]) == ("complete", record["seq"] + 2)
    assert idle["cursor_lsn"] > record["cursor_lsn"]


def test_a_run_that_waits_in_vain_exits_non_zero_and_leaves_no_trace(lake_stack: StackSettings) -> None:
    catalog = connect_catalog(lake_stack.lake)
    names = LakeNames()
    before = main_snapshots(catalog, names), records(catalog, names)
    stack.compose(lake_stack, "--profile", "capture", "stop", "bronze-writer")
    try:
        output = ledgerlake(lake_stack, "run", "--checkpoint-timeout", "1", exit_code=1)
    finally:
        stack.compose(lake_stack, "--profile", "capture", "start", "bronze-writer")
    assert "run failed: checkpoint" in output
    assert "bronze writer" in output
    assert "Traceback" not in output
    assert (main_snapshots(catalog, names), records(catalog, names)) == before


def test_duckdb_reads_the_published_tables_through_the_catalog(lake_stack: StackSettings) -> None:
    catalog = connect_catalog(lake_stack.lake)
    wait_until_in_bronze(catalog, write_sentinel(lake_stack))
    ledgerlake(lake_stack, "run")
    with connect_lake(lake_stack.lake) as conn:
        rows = conn.execute("SELECT id, balance_minor FROM silver.accounts ORDER BY id").fetchall()
    assert rows == [(row["id"], row["balance_minor"]) for row in source_rows(lake_stack, "accounts")]


def test_the_query_command_prints_what_is_published(lake_stack: StackSettings) -> None:
    ledgerlake(lake_stack, "run")
    accounts = len(source_rows(lake_stack, "accounts"))

    output = ledgerlake(lake_stack, "query", "SELECT count(*) AS accounts FROM silver.accounts")

    assert str(accounts) in output.split()
    output = ledgerlake(lake_stack, "query", "SELECT nothing FROM silver.accounts", exit_code=1)
    assert "query failed: " in output
    assert "Traceback" not in output


@pytest.mark.parametrize(
    "sql",
    [
        "UPDATE silver.accounts SET balance_minor = 0",
        "DELETE FROM silver.accounts",
        "INSERT INTO silver.accounts SELECT * FROM silver.accounts",
        "DROP TABLE silver.accounts",
    ],
)
def test_a_query_cannot_change_a_published_table(lake_stack: StackSettings, sql: str) -> None:
    """DuckDB's extension can write to Iceberg. `main` would then change without an audit."""
    catalog = connect_catalog(lake_stack.lake)
    before = main_snapshots(catalog, LakeNames())
    assert len(before) == 3

    output = ledgerlake(lake_stack, "query", sql, exit_code=1)

    assert "read-only" in output
    assert main_snapshots(catalog, LakeNames()) == before


def test_the_attached_catalog_is_read_only(lake_stack: StackSettings) -> None:
    """The second barrier, for what gets past the first one, such as an UPDATE inside a WITH."""
    ledgerlake(lake_stack, "run")  # DuckDB cannot read a table that never had a row
    with connect_lake(lake_stack.lake) as conn, pytest.raises(duckdb.Error, match="read-only"):
        conn.execute("UPDATE silver.accounts SET balance_minor = 0")


def test_a_table_that_never_had_a_row_gets_an_explanation(lake_stack: StackSettings) -> None:
    # DuckDB's own words are "Invalid Avro file block count or size". When a new version can read
    # such a table, this test fails and the explanation can go.
    names = new_lake(connect_catalog(lake_stack.lake))
    with (
        connect_lake(lake_stack.lake) as conn,
        pytest.raises(SystemExit, match="cannot read an Iceberg table that never had a row"),
    ):
        query(conn, f"SELECT count(*) FROM {names.silver_lines}")
