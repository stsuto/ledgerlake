"""Quarantine: source transactions that are in the source and that silver does not take.

A run writes them to `quarantine.rejected_events` before it writes silver. That does not decide
anything yet: the run can still be blocked, and the next run then reads the same transactions and
rejects them again. So the rows of a run count once that run is `complete`, and only then. Counting
all of them would subtract one transaction twice from what S1 expects.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from pyiceberg.catalog import Catalog

from lake.applier.assembly import ChangeEvent, SourceTransaction, change_event, image_text
from lake.tables import REJECTED_EVENTS, LakeNames, arrow_table

# `rejected_by` of a source transaction that a person cleared with `ledgerlake resolve`. The others
# are named after the check that rejected them: C1, C2 or C3.
RESOLVED = "resolve"


@dataclass(frozen=True)
class Rejected:
    """One source transaction that a run does not apply. Always the whole transaction."""

    transaction: SourceTransaction
    rejected_by: str
    reason: str


def set_aside_resolved(
    transactions: Sequence[SourceTransaction], resolutions: Mapping[tuple[int, int], str]
) -> tuple[list[SourceTransaction], list[Rejected]]:
    """Those still to be checked, and those that a person has cleared. `resolutions` has the reason
    by transaction id and LSN of the END marker."""
    remaining = []
    resolved = []
    for transaction in transactions:
        reason = resolutions.get((transaction.source_tx_id, transaction.end_lsn))
        if reason is None:
            remaining.append(transaction)
        else:
            resolved.append(Rejected(transaction, RESOLVED, reason))
    return remaining, resolved


def write_rejected(catalog: Catalog, names: LakeNames, run_id: str, rejected: Sequence[Rejected]) -> None:
    now = datetime.now(UTC)
    rows = [
        {
            "run_id": run_id,
            "source_tx_id": item.transaction.source_tx_id,
            "end_lsn": item.transaction.end_lsn,
            "rejected_by": item.rejected_by,
            "reason": item.reason,
            "source_table": event.source_table,
            "op": event.op,
            "lsn": event.lsn,
            "key": event.key,
            "before": image_text(event.before),
            "after": image_text(event.after),
            "rejected_at": now,
        }
        for item in rejected
        for event in item.transaction.events
    ]
    if rows:
        catalog.load_table(names.rejected_events).append(arrow_table(REJECTED_EVENTS, rows))


def quarantined_events(catalog: Catalog, names: LakeNames, run_ids: Collection[str]) -> list[ChangeEvent]:
    """The events that the runs in `run_ids` rejected."""
    rows = catalog.load_table(names.rejected_events).scan().to_arrow().to_pylist()
    return [change_event(row) for row in rows if row["run_id"] in run_ids]


def lines_of_deleted_entries(
    catalog: Catalog, names: LakeNames, transactions: Sequence[SourceTransaction]
) -> dict[str, set[int]]:
    """The ids of the published lines of every entry that `transactions` delete. The incident report
    needs them: an entry that was deleted without all of its lines cannot be resolved."""
    # str() because C4 looks at changes before the row contracts have judged them.
    deleted = {
        str(event.before.get("id"))
        for transaction in transactions
        for event in transaction.events
        if (event.source_table, event.op) == ("journal_entries", "d") and event.before is not None
    }
    lines: dict[str, set[int]] = {}
    if deleted:
        scan = catalog.load_table(names.silver_lines).scan(selected_fields=("id", "entry_id"))
        for row in scan.to_arrow().to_pylist():
            if row["entry_id"] in deleted:
                lines.setdefault(row["entry_id"], set()).add(row["id"])
    return lines


def published_ids(catalog: Catalog, names: LakeNames) -> tuple[set[str], set[int]]:
    """The ids of the entries and of the accounts on `main`, for C3."""
    entries, accounts = (
        catalog.load_table(name).scan(selected_fields=("id",)).to_arrow()["id"].to_pylist()
        for name in (names.silver_entries, names.silver_accounts)
    )
    return set(entries), set(accounts)
