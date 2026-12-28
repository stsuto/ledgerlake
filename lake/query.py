"""Look at the published tables with DuckDB, through the catalog.

    uv run python -m lake.query "SELECT code, currency, balance_minor FROM silver.accounts"

Reads `main`, so it shows what a run has published and nothing that is still on a branch.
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
    # Lakekeeper hands DuckDB short-lived credentials for object storage with each table.
    conn.execute(
        f"ATTACH '{WAREHOUSE}' AS lake "
        f"(TYPE iceberg, URI '{settings.lakekeeper_url}/catalog', AUTHORIZATION_TYPE 'none')"
    )
    conn.execute("USE lake.silver")
    return conn


def query(conn: duckdb.DuckDBPyConnection, sql: str) -> str:
    """The result as text."""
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


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(__doc__)
    # A redirected stdout on Windows cannot encode the table borders otherwise (ADR-0001).
    if isinstance(sys.stdout, io.TextIOWrapper):
        sys.stdout.reconfigure(encoding="utf-8")
    with connect_lake(load_lake_settings()) as conn:
        print(query(conn, sys.argv[1]))


if __name__ == "__main__":
    main()
