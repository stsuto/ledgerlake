"""Milestone 4, second pass: "`ledgerlake query` ... cannot write" (SPEC.md, "Architecture").

After the first pass, `query` runs one `SELECT` and nothing else, on a read-only attachment. But a
`SELECT` can call a table function, and DuckDB's `iceberg` extension has table functions that
commit to a table. The read-only attachment refuses most of them: a rollback, the expiry of
snapshots, a change of the table's properties. It lets one through: `iceberg_rewrite_data_files`
writes new data files and moves `main` to a new snapshot, with no run and no audit. On
`bronze.cdc_events` that commit has no offsets. The verifier tried it on a stack of its own: the
bronze writer failed its next commit, did not start again, and the next run gave up on its checkpoint.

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

from lake.catalog import connect_catalog
from lake.settings import REPO_ROOT, StackSettings
from lake.tables import SILVER_ACCOUNTS, LakeNames, arrow_table
from tests.integration.lakes import new_lake


def account(account_id: int) -> dict[str, object]:
    return {
        "id": account_id,
        "code": "MERCHANT_PAYABLE",
        "merchant_id": f"merchant-{account_id}",
        "currency": "EUR",
        "normal_side": "CREDIT",
        "allow_negative": False,
        "balance_minor": 100 * account_id,
        "held_minor": 0,
        "version": 0,
        "created_at": datetime(2026, 1, 1, tzinfo=UTC),
    }


@pytest.fixture(scope="module")
def catalog(lake_stack: StackSettings) -> Catalog:
    return connect_catalog(lake_stack.lake)


@pytest.fixture(scope="module")
def first_snapshots() -> dict[str, int]:
    """By table: the snapshot of the first append, noted when it was made."""
    return {}


@pytest.fixture(scope="module")
def names(catalog: Catalog, first_snapshots: dict[str, int]) -> LakeNames:
    """A lake of the test's own, whose accounts are in three data files and three snapshots: something
    to rewrite, something to go back to and something to expire."""
    own = new_lake(catalog)
    for account_id in (1, 2, 3):
        table = catalog.load_table(own.silver_accounts)
        table.append(arrow_table(SILVER_ACCOUNTS, [account(account_id)]))
        first_snapshots.setdefault(own.silver_accounts, what_is_stored(catalog, own)[1])
    return own


def what_is_stored(catalog: Catalog, names: LakeNames) -> tuple[str, int]:
    """The metadata file of the accounts table, which every commit replaces, and what `main` is."""
    table = catalog.load_table(names.silver_accounts)
    main = table.current_snapshot()
    assert main is not None
    return table.metadata_location, main.snapshot_id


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


def test_the_accounts_can_be_read(lake_stack: StackSettings, names: LakeNames) -> None:
    """Otherwise the tests below would pass for the wrong reason."""
    result = query(lake_stack, f"SELECT sum(balance_minor) AS total FROM {names.silver_accounts}")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "600" in result.stdout.split()


@pytest.mark.parametrize(
    "select",
    [
        # Compaction: new data files, and `main` on a new snapshot.
        "SELECT * FROM iceberg_rewrite_data_files('lake.{accounts}', rewrite_all := true)",
        "SELECT * FROM iceberg_rewrite_data_files('lake.{accounts}', min_input_files := 1)",
        "SELECT count(*) FROM (FROM iceberg_rewrite_data_files('lake.{accounts}', rewrite_all := true))",
        # Rollback, which the spec does not offer: `main` would go back to the first snapshot.
        "SELECT * FROM iceberg_rollback_to_snapshot('lake.{accounts}', {first_snapshot})",
        # The end of time travel to every earlier run.
        "SELECT * FROM iceberg_expire_snapshots('lake.{accounts}', older_than := now()::TIMESTAMP)",
        # The property that keeps a late writer from appending the same offsets again.
        "SELECT * FROM set_iceberg_table_properties('lake.{accounts}', {{'commit.retry.num-retries': '4'}})",
        "SELECT * FROM remove_iceberg_table_properties('lake.{accounts}', ['commit.retry.num-retries'])",
    ],
)
def test_no_table_function_in_a_select_commits_to_a_table(
    lake_stack: StackSettings,
    catalog: Catalog,
    names: LakeNames,
    first_snapshots: dict[str, int],
    select: str,
) -> None:
    before = what_is_stored(catalog, names)
    first = first_snapshots[names.silver_accounts]
    assert first != before[1]
    sql = select.format(accounts=names.silver_accounts, first_snapshot=first)

    result = query(lake_stack, sql)

    assert what_is_stored(catalog, names) == before, result.stdout + result.stderr
