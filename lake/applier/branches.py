"""The audit branches of a run: where silver is written before anyone can read it.

A branch is a named pointer to a snapshot, next to `main`. Commits to it create snapshots that
readers of `main` never see. Branches are per table, so a run has one on each silver table, all
with the same name.
"""

from __future__ import annotations

from typing import Any

from pyiceberg.catalog import Catalog

from lake.applier.silver_rows import SilverRows
from lake.tables import SILVER_ACCOUNTS, SILVER_ENTRIES, SILVER_LINES, LakeNames, arrow_table

PREFIX = "audit_"


def drop_audit_branches(catalog: Catalog, names: LakeNames) -> None:
    """Drop what earlier runs left. A blocked run keeps its branches for inspection until now;
    their snapshots stay readable by id."""
    for name in names.silver:
        table = catalog.load_table(name)
        for branch in [ref for ref in table.metadata.refs if ref.startswith(PREFIX)]:
            table.manage_snapshots().remove_branch(branch).commit()


def write_branches(catalog: Catalog, names: LakeNames, run_id: str, rows: SilverRows) -> dict[str, int]:
    """Write `rows` to a new branch on each silver table. Returns each branch's snapshot id."""
    branch = f"{PREFIX}{run_id}"
    # Create all three before any write. PyIceberg does not refuse a write to a branch that does
    # not exist: it starts a snapshot without a parent, and publishing that would replace the
    # whole table (ADR-0001, question 5).
    for name in names.silver:
        table = catalog.load_table(name)
        main = table.current_snapshot()
        if main is None:
            raise RuntimeError(f"{name} has no snapshot to branch from. Run `uv run ledgerlake init`.")
        table.manage_snapshots().create_branch(snapshot_id=main.snapshot_id, branch_name=branch).commit()

    # An account changes, so its newest image replaces the old row. Journal rows never change.
    if rows.accounts:
        table = catalog.load_table(names.silver_accounts)
        table.upsert(arrow_table(SILVER_ACCOUNTS, rows.accounts), branch=branch)
    _append(catalog, names.silver_entries, branch, arrow_table(SILVER_ENTRIES, rows.entries))
    _append(catalog, names.silver_lines, branch, arrow_table(SILVER_LINES, rows.lines))
    return {name: _head(catalog, name, branch) for name in names.silver}


def _append(catalog: Catalog, name: str, branch: str, table: Any) -> None:
    if table.num_rows:
        catalog.load_table(name).append(table, branch=branch)


def _head(catalog: Catalog, name: str, branch: str) -> int:
    snapshot = catalog.load_table(name).snapshot_by_name(branch)
    assert snapshot is not None
    return snapshot.snapshot_id
