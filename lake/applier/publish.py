"""Publish: move `main` of the three silver tables to the snapshots that passed the audit.

This is the only place where a run changes what readers see. It is our own step, because
PyIceberg 0.12.0 cannot fast-forward a branch, and its `set_current_snapshot` accepts any
snapshot: without the ancestor check a stale run would replace rows that another run published
(ADR-0001, question 5).
"""

from __future__ import annotations

from collections.abc import Mapping

from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.table import Table
from pyiceberg.table.snapshots import is_ancestor_of


class PublishRejected(Exception):
    """`main` was not moved. `published` names the tables that had moved before the rejection."""

    def __init__(self, reason: str, published: list[str]) -> None:
        super().__init__(reason)
        self.published = published


def publish(catalog: Catalog, targets: Mapping[str, int]) -> None:
    """Move `main` of each table in `targets` to its target snapshot, in the order given."""
    # Look at all three before moving any. Three tables are three commits, so what can be known
    # beforehand must not be found out half way.
    for name, target in targets.items():
        _require_ancestor(catalog.load_table(name), target, published=[])

    published: list[str] = []
    for name, target in targets.items():
        move_main(catalog.load_table(name), target, published)
        published.append(name)


def move_main(table: Table, target: int, published: list[str]) -> None:
    """Move `main` in one commit made from the metadata in `table`, which is loaded once.

    The commit carries the requirement that `main` is still the snapshot in that metadata. If
    another run published after the load, the catalog rejects the commit.
    """
    _require_ancestor(table, target, published)
    if _main(table) == target:
        return  # the run had no rows for this table
    try:
        table.manage_snapshots().set_current_snapshot(snapshot_id=target).commit()
    except CommitFailedException as error:
        raise PublishRejected(
            f"{_name(table)}: the catalog rejected the commit: {error}", published
        ) from error


def _require_ancestor(table: Table, target: int, published: list[str]) -> None:
    main = _main(table)
    if main is None or not is_ancestor_of(target, main, table.metadata):
        raise PublishRejected(f"{_name(table)}: main ({main}) is not an ancestor of {target}", published)


def _main(table: Table) -> int | None:
    snapshot = table.current_snapshot()
    return None if snapshot is None else snapshot.snapshot_id


def _name(table: Table) -> str:
    return ".".join(table.name())
