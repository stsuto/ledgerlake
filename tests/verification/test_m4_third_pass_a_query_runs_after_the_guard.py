"""Milestone 4, third pass: `ledgerlake query` after it got its list of table functions.

Three things, all without a stack: the guard reads the text of a query and DuckDB runs it in memory.

1. A query that the guard lets through must then run. At the commit that added the list it did not:
   the guard read one row of its own question to DuckDB and left that result open, and DuckDB
   refused the query that came after it on the same connection. Every `SELECT` of the README, the
   demo's scenario 5, `resolve` without `--yes` and the commands of the incident reports failed.
   `tests/unit/test_query.py` calls the guard alone, so it did not see this.
2. The guard finds a table function wherever a `SELECT` can hold one. The builder's test has five
   places; these are others.
3. One place it does not look at, because the parse tree does not have it: a named window that
   nothing uses. That is safe only as long as DuckDB does not run it either, and this is held here.
"""

from __future__ import annotations

import re

import duckdb
import pytest

from lake.duckdb_extensions import connect_duckdb
from lake.query import query, require_only_reading
from lake.settings import REPO_ROOT

DOCS = [REPO_ROOT / "README.md", *sorted((REPO_ROOT / "docs" / "learning").glob("*.md"))]
# Stands for any table function that is not on the list. Nothing here is run with it.
WRITES = "iceberg_rewrite_data_files('lake.silver.accounts')"


def test_a_query_that_is_let_through_is_run() -> None:
    with connect_duckdb() as conn:
        assert "42" in query(conn, "SELECT 42 AS answer").split()


def test_the_connection_can_be_used_again_after_a_query_and_after_a_refusal() -> None:
    with connect_duckdb() as conn:
        assert "3" in query(conn, "SELECT count(*) AS n FROM range(3)").split()
        with pytest.raises(SystemExit, match="query is read-only"):
            query(conn, f"SELECT * FROM {WRITES}")
        assert "2" in query(conn, "SELECT count(*) AS n FROM unnest([1, 2])").split()


def queries_of_the_docs() -> list[str]:
    """Every query that the README and the study notes tell a reader to type."""
    found = []
    for doc in DOCS:
        for line in doc.read_text(encoding="utf-8").splitlines():
            if match := re.search(r'(?:ledgerlake query|python -m lake\.query) "(.*)"\s*$', line):
                found.append(match[1].replace("<snapshot id>", "5"))
    return found


def test_the_guard_lets_every_select_of_the_docs_through() -> None:
    selects = [sql for sql in queries_of_the_docs() if sql.upper().startswith(("SELECT", "WITH", "FROM"))]
    assert len(selects) >= 10
    with connect_duckdb() as conn:
        for sql in selects:
            require_only_reading(conn, sql)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM main.{w}",
        "SELECT * FROM {w} AS range",
        "SELECT * FROM range((SELECT count(*) FROM {w}))",
        "SELECT * FROM silver.accounts AT (VERSION => (SELECT count(*) FROM {w}))",
        "SELECT 1 LIMIT (SELECT count(*) FROM {w})",
        "SELECT 1 AS a ORDER BY (SELECT count(*) FROM {w})",
        "SELECT count(*) FROM range(3) HAVING count(*) > (SELECT count(*) FROM {w})",
        "SELECT row_number() OVER () AS n FROM range(3) QUALIFY n > (SELECT count(*) FROM {w})",
        "SELECT count(*) FILTER (WHERE (SELECT count(*) FROM {w}) > 0) FROM range(3)",
        "SELECT list_transform([1], x -> (SELECT count(*) FROM {w}))",
        "SELECT * FROM range(3) GROUP BY GROUPING SETS ((range), ((SELECT count(*) FROM {w})))",
        "SELECT * FROM range(3) AS r LEFT JOIN LATERAL (SELECT * FROM {w}) ON true",
        "WITH RECURSIVE a(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM a, {w} WHERE n < 2) SELECT * FROM a",
        "WITH a AS MATERIALIZED (FROM {w}) SELECT 1",
        "VALUES ((SELECT count(*) FROM {w}))",
        "DESCRIBE SELECT * FROM {w}",
        "SELECT * FROM (SUMMARIZE FROM {w})",
        "SELECT * FROM {w} PIVOT (sum(b) FOR a IN (1, 2))",
        # A named window that is used, directly and through another one.
        "SELECT sum(range) OVER w FROM range(3) WINDOW w AS (ORDER BY (SELECT count(*) FROM {w}))",
        "SELECT sum(range) OVER v FROM range(3) WINDOW w AS (ORDER BY (SELECT count(*) FROM {w})), v AS (w)",
    ],
)
def test_the_guard_finds_a_table_function_in_other_places(sql: str) -> None:
    with (
        connect_duckdb() as conn,
        pytest.raises(SystemExit, match="does not call iceberg_rewrite_data_files"),
    ):
        require_only_reading(conn, sql.format(w=WRITES))


def test_a_window_that_nothing_uses_is_not_run() -> None:
    """The guard lets this through: DuckDB's parser drops a named window that no expression uses, so
    the parse tree does not show what is in it. `error()` stands for a function that writes. If a
    later DuckDB ran the window, this test would fail, and the guard would have a gap."""
    ran = "(SELECT error('this was run'))"
    with connect_duckdb() as conn:
        # The same subquery where it is used: it is run, and says so.
        with pytest.raises(duckdb.Error, match="this was run"):
            conn.execute(f"SELECT count(*) AS n FROM range(3) WHERE {ran} IS NULL").fetchall()
        unused = f"SELECT count(*) AS n FROM range(3) WINDOW w AS (ORDER BY {ran})"
        require_only_reading(conn, unused.replace(ran, f"(SELECT count(*) FROM {WRITES})"))
        assert conn.execute(unused).fetchall() == [(3,)]
