"""Milestone 4: "`ledgerlake query` ... cannot write" (SPEC.md, "Architecture").

The builder's test types four statements at `silver.accounts`. These tests look for other ways in:
other kinds of statement, the tables that are not silver, a write behind a read, and a second
attachment of the catalog that the same command makes for itself.

Every statement is aimed at a lake of the test's own (`LakeNames` with a suffix). A command that
does write then writes there, and not to a published table of the stack.
"""

from __future__ import annotations

import os
import subprocess
import sys
from datetime import UTC, datetime

import pytest
from pyiceberg.catalog import Catalog

from lake.catalog import WAREHOUSE, connect_catalog
from lake.settings import REPO_ROOT, StackSettings
from lake.tables import SILVER_ACCOUNTS, LakeNames, arrow_table
from tests.integration.lakes import new_lake

ACCOUNT = {
    "id": 1,
    "code": "BANK_CASH",
    "merchant_id": None,
    "currency": "EUR",
    "normal_side": "DEBIT",
    "allow_negative": True,
    "balance_minor": 100,
    "held_minor": 0,
    "version": 0,
    "created_at": datetime(2026, 1, 1, tzinfo=UTC),
}


@pytest.fixture(scope="module")
def catalog(lake_stack: StackSettings) -> Catalog:
    return connect_catalog(lake_stack.lake)


@pytest.fixture(scope="module")
def names(catalog: Catalog) -> LakeNames:
    """A lake of the test's own, with one account in it: DuckDB cannot read a table that never had
    a row, and an UPDATE has to read."""
    own = new_lake(catalog)
    catalog.load_table(own.silver_accounts).append(arrow_table(SILVER_ACCOUNTS, [ACCOUNT]))
    return own


def tables_of(names: LakeNames) -> tuple[str, ...]:
    return (*names.silver, names.bronze_events, names.audit_runs, names.rejected_events, names.resolutions)


def what_is_stored(catalog: Catalog, names: LakeNames) -> dict[str, object]:
    """The metadata file of every table of the lake, and the tables that each of its namespaces has.
    Any commit to a table gives it a new metadata file."""
    stored: dict[str, object] = {
        name: catalog.load_table(name).metadata_location for name in tables_of(names)
    }
    for namespace in sorted({name.split(".")[0] for name in tables_of(names)}):
        stored[f"tables of {namespace}"] = sorted(catalog.list_tables(namespace))
    return stored


def query(settings: StackSettings, sql: str) -> subprocess.CompletedProcess[str]:
    """`ledgerlake query <sql>`, as a person would type it. Whatever its exit code is."""
    return subprocess.run(
        [sys.executable, "-m", "lake.cli", "query", sql],
        cwd=REPO_ROOT,
        env={**os.environ, **settings.env},
        capture_output=True,
        text=True,
        encoding="utf-8",
        check=False,
    )


def test_the_account_can_be_read(lake_stack: StackSettings, names: LakeNames) -> None:
    """Otherwise the tests below would pass for the wrong reason."""
    result = query(lake_stack, f"SELECT balance_minor FROM {names.silver_accounts}")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "100" in result.stdout.split()


@pytest.mark.parametrize(
    "statement",
    [
        "CREATE TABLE {silver}.sneaked_in AS SELECT 1 AS x",
        "ALTER TABLE {accounts} ADD COLUMN memo VARCHAR",
        "TRUNCATE {accounts}",
        "MERGE INTO {accounts} AS t USING (SELECT 1 AS id) AS s ON t.id = s.id "
        "WHEN MATCHED THEN UPDATE SET balance_minor = 0",
        # Not silver, but a row here decides what the next run applies, or what S1 expects.
        "INSERT INTO {resolutions} VALUES (1, 1, 'typed into a query', now())",
        "DELETE FROM {rejected_events}",
        "INSERT INTO {bronze} SELECT * FROM {bronze}",
        "DELETE FROM {audit_runs}",
        # A write behind a read, in one command.
        "SELECT count(*) FROM {accounts}; UPDATE {accounts} SET balance_minor = 0",
    ],
)
def test_no_statement_typed_into_query_changes_a_table(
    lake_stack: StackSettings, catalog: Catalog, names: LakeNames, statement: str
) -> None:
    sql = statement.format(
        silver=names.silver_accounts.split(".")[0],
        accounts=names.silver_accounts,
        resolutions=names.resolutions,
        rejected_events=names.rejected_events,
        bronze=names.bronze_events,
        audit_runs=names.audit_runs,
    )
    before = what_is_stored(catalog, names)

    result = query(lake_stack, sql)

    assert what_is_stored(catalog, names) == before, result.stdout + result.stderr
    assert result.returncode != 0, result.stdout + result.stderr


@pytest.mark.parametrize(
    "write",
    [
        "UPDATE rw.{accounts} SET balance_minor = balance_minor + 1",
        "INSERT INTO rw.{resolutions} VALUES (1, 1, 'typed into a query', now())",
    ],
)
def test_a_second_attachment_made_by_the_same_command_cannot_write(
    lake_stack: StackSettings, catalog: Catalog, names: LakeNames, write: str
) -> None:
    """The command attaches the catalog read-only, and runs whatever it is given. That can be two
    statements: one that attaches the same catalog again without READ_ONLY, and one that writes
    through it. `main` would then move with no run and no audit, through the command of which the
    spec says that it cannot write."""
    attach = (
        f"ATTACH '{WAREHOUSE}' AS rw (TYPE iceberg, URI '{lake_stack.lake.lakekeeper_url}/catalog', "
        "AUTHORIZATION_TYPE 'none')"
    )
    sql = f"{attach}; {write.format(accounts=names.silver_accounts, resolutions=names.resolutions)}"
    before = what_is_stored(catalog, names)

    result = query(lake_stack, sql)

    assert what_is_stored(catalog, names) == before, result.stdout + result.stderr
