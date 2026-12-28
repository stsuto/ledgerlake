"""The publish step: `main` moves only forward, and only if nobody else moved it."""

from __future__ import annotations

from collections.abc import Mapping

import pytest
from pyiceberg.catalog import Catalog

from lake.applier.branches import write_branches
from lake.applier.publish import PublishRejected, move_main, move_tables, require_ancestors
from lake.applier.silver_rows import SilverRows
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from tests.integration.lakes import main_snapshots, new_lake, published
from tests.unit.test_audit_checks import account, entry, line


@pytest.fixture
def catalog(lake_stack: StackSettings) -> Catalog:
    return connect_catalog(lake_stack.lake)


@pytest.fixture
def names(catalog: Catalog) -> LakeNames:
    return new_lake(catalog)


def publish(catalog: Catalog, targets: Mapping[str, int]) -> None:
    """The two halves of a publish, without the run records between them."""
    require_ancestors(catalog, targets)
    move_tables(catalog, targets)


def one_entry(number: int) -> SilverRows:
    entry_id = f"entry-{number}"
    lines = [line(number * 10, entry_id, 1, "DEBIT", 5), line(number * 10 + 1, entry_id, 2, "CREDIT", 5)]
    return SilverRows(accounts=[account(1), account(2)], entries=[entry(entry_id)], lines=lines)


def entry_ids(catalog: Catalog, names: LakeNames) -> list[str]:
    return [row["id"] for row in published(catalog, names.silver_entries)]


def test_a_branch_is_invisible_until_it_is_published(catalog: Catalog, names: LakeNames) -> None:
    before = main_snapshots(catalog, names)

    targets = write_branches(catalog, names, "run1", one_entry(1))

    assert main_snapshots(catalog, names) == before
    assert entry_ids(catalog, names) == []
    publish(catalog, targets)
    assert main_snapshots(catalog, names) == targets
    assert entry_ids(catalog, names) == ["entry-1"]


def test_a_stale_run_cannot_replace_what_another_run_published(catalog: Catalog, names: LakeNames) -> None:
    first = write_branches(catalog, names, "first", one_entry(1))
    stale = write_branches(catalog, names, "stale", one_entry(2))
    publish(catalog, first)

    with pytest.raises(PublishRejected, match="not an ancestor") as rejected:
        publish(catalog, stale)

    assert rejected.value.published == []
    assert main_snapshots(catalog, names) == first
    assert entry_ids(catalog, names) == ["entry-1"]


def test_one_stale_table_stops_all_three(catalog: Catalog, names: LakeNames) -> None:
    first = write_branches(catalog, names, "first", one_entry(1))
    stale = write_branches(catalog, names, "stale", one_entry(2))
    # Only the last table in publishing order moves ahead of the stale run.
    lines = names.silver_lines
    publish(catalog, {lines: first[lines]})
    before = main_snapshots(catalog, names)

    with pytest.raises(PublishRejected, match="not an ancestor"):
        publish(catalog, stale)

    # Accounts and entries could have moved. They did not, because all three are checked first.
    assert main_snapshots(catalog, names) == before


def test_the_catalog_rejects_a_commit_when_main_moved_after_the_load(
    catalog: Catalog, names: LakeNames
) -> None:
    first = write_branches(catalog, names, "first", one_entry(1))
    second = write_branches(catalog, names, "second", one_entry(2))
    table = names.silver_entries
    loaded = catalog.load_table(table)  # here `main` is still an ancestor of both targets
    publish(catalog, first)

    with pytest.raises(PublishRejected, match="the catalog rejected the commit"):
        move_main(loaded, second[table], published=[])

    assert entry_ids(catalog, names) == ["entry-1"]
