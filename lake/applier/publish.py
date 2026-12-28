"""Publish: move `main` of the three silver tables to the snapshots that passed the audit.

This is the only place where a run changes what readers see. Three tables are three commits, and
the process can die between any two of them. So a run first writes down what it is about to do, in
a `publishing` record. If it dies, the next run reads that record and does the rest.

Moving `main` is our own step, because PyIceberg 0.12.0 cannot fast-forward a branch, and its
`set_current_snapshot` accepts any snapshot: without the ancestor check a stale run would replace
rows that another run published (ADR-0001, question 5).
"""

from __future__ import annotations

from collections.abc import Mapping

from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import CommitFailedException
from pyiceberg.table import Table
from pyiceberg.table.snapshots import is_ancestor_of

from lake.applier.run_records import (
    BLOCKED,
    COMPLETE,
    Record,
    close_publish,
    closing_record,
    record_targets,
    unfinished_publishes,
)
from lake.crashpoints import crash_point
from lake.tables import LakeNames


class PublishRejected(Exception):
    """`main` was not moved. `published` names the tables that were at their target before the
    rejection."""

    def __init__(self, reason: str, published: list[str]) -> None:
        super().__init__(reason)
        self.published = published


def recover(catalog: Catalog, names: LakeNames) -> list[Record]:
    """Finish every publish that a dead run left behind. Returns the records that closed them.

    The run that wrote `publishing` had passed its audit, so there is nothing to check again: the
    three snapshots are the ones that were audited.
    """
    return [finish_publish(catalog, names, record) for record in unfinished_publishes(catalog, names)]


def finish_publish(catalog: Catalog, names: LakeNames, publishing: Record) -> Record:
    """Do what a `publishing` record says, from wherever it was left, and close it.

    The run that wrote the record and a run that recovers it both come through here. Every step
    can be repeated: a table that is already at its target is left alone, and a publish is closed
    once. Returns the record that closed it, `complete` or `blocked`.
    """
    try:
        move_tables(catalog, record_targets(names, publishing))
    except PublishRejected as error:
        # A run that lost its lock on the way may find that another one has finished its publish
        # and gone on from there.
        closed = closing_record(catalog, names, publishing)
        if closed is not None:
            return closed
        if error.published:
            # Some tables have moved and some cannot. The `publishing` record stays, so every
            # later run stops here too, until a person has looked.
            raise
        return close_publish(catalog, names, publishing, BLOCKED, reason=f"publish rejected: {error}")
    return close_publish(catalog, names, publishing, COMPLETE)


def require_ancestors(catalog: Catalog, targets: Mapping[str, int]) -> None:
    """Look at all three tables before moving any, so that what can be known beforehand is not
    found out half way."""
    for name, target in targets.items():
        _require_ancestor(catalog.load_table(name), target, published=[])


def move_tables(catalog: Catalog, targets: Mapping[str, int]) -> None:
    """Move `main` of each table in `targets` to its target snapshot, in the order given."""
    published: list[str] = []
    for name, target in targets.items():
        move_main(catalog.load_table(name), target, published)
        published.append(name)
        crash_point(f"publish.after_{name.split('.')[1]}")


def move_main(table: Table, target: int, published: list[str]) -> None:
    """Move `main` in one commit made from the metadata in `table`, which is loaded once.

    The commit carries the requirement that `main` is still the snapshot in that metadata. If
    another run published after the load, the catalog rejects the commit.
    """
    if _main(table) == target:
        return  # the run had no rows for this table, or it moved before the run died
    _require_ancestor(table, target, published)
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
