"""What `ledgerlake query` lets through. Without a stack: this part only reads the text of the query.
That the commands really write nothing is tested on real tables, in tests/verification/test_m4_*."""

from __future__ import annotations

import pytest

from lake.audit.incident import transaction_query
from lake.audit.reproduce import check_query
from lake.demo import BALANCES
from lake.duckdb_extensions import connect_duckdb
from lake.query import query, require_only_reading
from lake.tables import LakeNames
from tests.unit.test_reproduce import DUCKDB_CHECKS, inputs


@pytest.mark.parametrize(
    "sql",
    [
        *(check_query(check, inputs()) for check in DUCKDB_CHECKS),  # the commands of incident reports
        transaction_query(LakeNames(), 812, 99),
        BALANCES.format(at=" AT (VERSION => 5)"),
        "FROM silver.accounts",
        "DESCRIBE silver.accounts",
        "SHOW ALL TABLES",
        "SELECT * FROM iceberg_snapshots(silver.accounts)",
        "SELECT * FROM range(3) AS r(n), unnest([1, 2]) AS u(x)",
    ],
)
def test_a_query_that_reads_is_let_through(sql: str) -> None:
    with connect_duckdb() as conn:
        require_only_reading(conn, sql)


@pytest.mark.parametrize(
    "sql",
    [
        "",
        "UPDATE silver.accounts SET balance_minor = 0",
        "SELECT 1; SELECT 2",
        "ATTACH 'x' AS y; UPDATE y.a SET b = 1",
        "COPY (SELECT 1) TO 'file.csv'",
        "EXPLAIN ANALYZE UPDATE silver.accounts SET balance_minor = 0",
        "SELECT * FROM iceberg_rewrite_data_files('lake.silver.accounts')",
        # However deep it stands, and however it is written.
        "WITH a AS (SELECT 1 AS x) SELECT (SELECT count(*) FROM iceberg_rewrite_data_files('t')) FROM a",
        "SELECT 1 WHERE 1 IN (SELECT 1 FROM ICEBERG_Rewrite_Data_Files('t'))",
        "SELECT 1 UNION ALL SELECT 1 FROM range(1), LATERAL (FROM \"iceberg_rewrite_data_files\"('t'))",
        "SUMMARIZE SELECT * FROM iceberg_rewrite_data_files('t')",
        # One that nobody has heard of, and one that runs SQL from a text.
        "SELECT * FROM iceberg_something_new('t')",
        "SELECT * FROM query('SELECT 1')",
    ],
)
def test_anything_else_is_refused(sql: str) -> None:
    with connect_duckdb() as conn, pytest.raises(SystemExit, match="query is read-only"):
        require_only_reading(conn, sql)


def test_what_is_let_through_is_also_run() -> None:
    """The guard asks DuckDB about the text on the same connection. It must leave it free."""
    with connect_duckdb() as conn:
        for number in (41, 42):
            assert str(number) in query(conn, f"SELECT {number} AS answer")
