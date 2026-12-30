"""Look at the published tables with DuckDB, through the catalog.

    uv run ledgerlake query "SELECT code, currency, balance_minor FROM silver.accounts"

`uv run python -m lake.query "..."` does the same; the incident reports use it. Both read `main`, so
they show what a run has published and nothing that is still on a branch.
"""

from __future__ import annotations

import io
import json
import sys
from collections.abc import Iterator
from typing import Any

import duckdb

from lake.catalog import WAREHOUSE
from lake.duckdb_extensions import connect_duckdb, load
from lake.settings import LakeSettings, load_lake_settings

# The table functions that a query may call: known to read, and nothing else. A list of those that
# write would miss the next one.
READING_FUNCTIONS = {"generate_series", "iceberg_snapshots", "json_each", "json_tree", "range", "unnest"}


def connect_lake(settings: LakeSettings) -> duckdb.DuckDBPyConnection:
    """A DuckDB connection in which `silver.accounts` is the published table."""
    conn = connect_duckdb()
    load(conn)
    # Lakekeeper hands DuckDB short-lived credentials for object storage with each table. They allow
    # writing, and so does DuckDB's extension: without READ_ONLY, an UPDATE typed here would change
    # `main` of a silver table with no run and no audit.
    conn.execute(
        f"ATTACH '{WAREHOUSE}' AS lake "
        f"(TYPE iceberg, URI '{settings.lakekeeper_url}/catalog', AUTHORIZATION_TYPE 'none', READ_ONLY)"
    )
    conn.execute("USE lake.silver")
    return conn


def query(conn: duckdb.DuckDBPyConnection, sql: str) -> str:
    """The result of one SELECT, as text."""
    require_only_reading(conn, sql)
    try:
        return str(conn.sql(sql))
    except duckdb.InvalidInputException as error:
        # The empty snapshot that `init` makes has a manifest list without entries, and DuckDB 2.0.1
        # cannot read such a file. PyIceberg can, so runs and the audit are not affected.
        if "Invalid Avro file" not in str(error):
            raise
        raise SystemExit(
            "DuckDB cannot read an Iceberg table that never had a row, and a table in this query is one. "
            "Publish something first: `uv run ledgerlake dev seed`, then `uv run ledgerlake run`."
        ) from error


def require_only_reading(conn: duckdb.DuckDBPyConnection, sql: str) -> None:
    """Refuse what READ_ONLY does not stop. DuckDB's own parser says what is in the text."""
    # READ_ONLY protects one attachment. A command with several statements could attach the same
    # catalog again without it, and then UPDATE through that.
    kinds = [statement.type for statement in conn.extract_statements(sql)]
    if kinds != [duckdb.StatementType.SELECT]:
        raise SystemExit("query is read-only: it runs one SELECT, and nothing else")
    # A SELECT can call a table function, and some of them commit: `iceberg_rewrite_data_files` moves
    # `main` in spite of READ_ONLY. On bronze, that would stop the writer for good.
    # fetchall, to the end: DuckDB refuses the next query while a result of `execute` is open.
    [(tree,)] = conn.execute("SELECT json_serialize_sql($1::VARCHAR)", [sql]).fetchall()
    parsed = json.loads(tree)
    if parsed.get("error", True):
        raise SystemExit("query is read-only: DuckDB cannot say what is in this SELECT")
    if unknown := sorted(set(_table_functions(parsed)) - READING_FUNCTIONS):
        raise SystemExit(f"query is read-only: it does not call {', '.join(unknown)}")


def _table_functions(node: Any) -> Iterator[str]:
    """The name of every table function in the parsed statement, however deep it stands."""
    if isinstance(node, dict):
        if node.get("type") == "TABLE_FUNCTION":
            yield node["function"]["function_name"]
        node = list(node.values())
    if isinstance(node, list):
        for child in node:
            yield from _table_functions(child)


def print_query(settings: LakeSettings, sql: str) -> int:
    """Print the result, or DuckDB's message. Returns the exit code."""
    try:
        with connect_lake(settings) as conn:
            print(query(conn, sql))
    except duckdb.Error as error:
        print(f"query failed: {error}")
        return 1
    return 0


def use_utf8() -> None:
    """A redirected stdout on Windows cannot encode the borders of a table otherwise (ADR-0001)."""
    if isinstance(sys.stdout, io.TextIOWrapper):
        sys.stdout.reconfigure(encoding="utf-8")


def main() -> int:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    use_utf8()
    return print_query(load_lake_settings(), sys.argv[1])


if __name__ == "__main__":
    sys.exit(main())
