"""Look at the published tables with DuckDB, through the catalog.

    uv run ledgerlake query "SELECT code, currency, balance_minor FROM silver.accounts"

`uv run python -m lake.query "..."` does the same; the incident reports use it. Both read `main`, so
they show what a run has published and nothing that is still on a branch.
"""

from __future__ import annotations

import io
import sys

import duckdb

from lake.catalog import WAREHOUSE
from lake.duckdb_extensions import connect_duckdb, load
from lake.settings import LakeSettings, load_lake_settings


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
    # DuckDB's own parser says what each statement is. READ_ONLY protects one attachment; without this,
    # a command could hold a second ATTACH of the same catalog, and then an UPDATE through that.
    kinds = [statement.type for statement in conn.extract_statements(sql)]
    if kinds != [duckdb.StatementType.SELECT]:
        raise SystemExit("query is read-only: it runs one SELECT, and nothing else")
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
