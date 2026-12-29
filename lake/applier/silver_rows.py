"""Turn whole source transactions into the rows a run writes to the three silver tables."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from lake.applier.assembly import ChangeEvent, SourceTransaction, UnsupportedChange
from lake.applier.contracts import ContractBroken, parse

# What silver can take: c is an insert, u an update. Everything else stops the run: a delete, a
# truncate, a snapshot read, an update of a table that is append-only, a table nobody declared.
SUPPORTED_OPS = {
    "accounts": ("c", "u"),
    "journal_entries": ("c",),
    "journal_lines": ("c",),
    "source_checkpoints": ("c",),
}


@dataclass(frozen=True)
class SilverRows:
    accounts: list[dict[str, Any]]  # to upsert by id
    entries: list[dict[str, Any]]  # to append
    lines: list[dict[str, Any]]  # to append


def silver_rows(transactions: Sequence[SourceTransaction]) -> SilverRows:
    """`transactions` must be in commit order, as `assemble` returns them."""
    # By id: an upsert rejects two rows with one key. The transactions come in commit order and
    # their events in LSN order, so the image that is written last is the newest.
    accounts: dict[int, dict[str, Any]] = {}
    entries: list[dict[str, Any]] = []
    lines: list[dict[str, Any]] = []
    for transaction in transactions:
        for event in transaction.events:
            row = _new_row(event)
            if event.source_table == "accounts":
                accounts[row["id"]] = row
            elif event.source_table == "journal_entries":
                entries.append(row)
            elif event.source_table == "journal_lines":
                lines.append(row)
            # A row of source_checkpoints is not ledger data and has no silver table.
    return SilverRows(accounts=list(accounts.values()), entries=entries, lines=lines)


def refuse_unsupported_op(event: ChangeEvent) -> None:
    if event.op not in SUPPORTED_OPS.get(event.source_table, ()):
        raise UnsupportedChange(event.source_tx_id, f"op {event.op!r} on table {event.source_table!r}")


def _new_row(event: ChangeEvent) -> dict[str, Any]:
    # C4 and C1 to C3 have removed everything that is refused here (validate.py). This is the last
    # look before silver is written: a change that slipped past them must stop the run, by name.
    refuse_unsupported_op(event)
    if event.after is None:
        raise UnsupportedChange(event.source_tx_id, f"{event.source_table} {event.key} has no new row image")
    try:
        return parse(event.source_table, event.after)
    except ContractBroken as error:
        raise UnsupportedChange(
            event.source_tx_id,
            f"{event.source_table} {event.key} does not fit its silver table: {error.reason}",
        ) from error
