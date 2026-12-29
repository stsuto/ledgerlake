"""Checks C1 to C3: decide which source transactions a run applies and which go to quarantine.

C1 and C2 judge one row alone (contracts.py). C3 judges what a row refers to. One bad row rejects
its whole source transaction: applying the rest would publish half an entry.
"""

from __future__ import annotations

from collections.abc import Sequence, Set
from typing import Any

from lake.applier.assembly import ChangeEvent, SourceTransaction
from lake.applier.contracts import ContractBroken, parse
from lake.applier.quarantine import Rejected
from lake.applier.silver_rows import refuse_unsupported_op


def validate(
    transactions: Sequence[SourceTransaction], published_entries: Set[str], published_accounts: Set[int]
) -> tuple[list[SourceTransaction], list[Rejected]]:
    """The accepted and the rejected transactions. `transactions` must be in commit order.

    The two sets are the ids in published silver. C4 has passed before this: a change that it should
    have stopped raises UnsupportedChange here, because quarantine would hide it.
    """
    accepted: list[SourceTransaction] = []
    rejected: list[Rejected] = []
    entries = set(published_entries)
    accounts = set(published_accounts)
    for transaction in transactions:
        for event in transaction.events:
            refuse_unsupported_op(event)
        try:
            rows = [(event, _new_row(event)) for event in transaction.events]
            # Its own rows count, in any order: the transaction is applied whole or not at all.
            own_entries = _inserted_ids(rows, "journal_entries")
            own_accounts = _inserted_ids(rows, "accounts")
            for event, row in rows:
                _check_references(event, row, (entries, own_entries), (accounts, own_accounts))
        except ContractBroken as error:
            # `entries` and `accounts` stay as they were. Whatever refers to this transaction later
            # is rejected too, instead of reaching silver with nothing to refer to.
            rejected.append(Rejected(transaction, error.check, error.reason))
        else:
            accepted.append(transaction)
            entries |= own_entries
            accounts |= own_accounts
    return accepted, rejected


def _new_row(event: ChangeEvent) -> dict[str, Any]:
    """C1 and C2, on both images. Returns the new row."""
    if event.after is None:
        raise ContractBroken("C1", f"{_name(event)}: no new row image")
    if event.before is not None:
        _parse(event, event.before, f"{_name(event)}, old row")
    return _parse(event, event.after, _name(event))


def _parse(event: ChangeEvent, image: dict[str, Any], name: str) -> dict[str, Any]:
    try:
        return parse(event.source_table, image)
    except ContractBroken as error:
        raise ContractBroken(error.check, f"{name}: {error.reason}") from error


def _inserted_ids(rows: Sequence[tuple[ChangeEvent, dict[str, Any]]], table: str) -> set[Any]:
    # Inserts only. An update of an account whose insert was rejected does not make it exist.
    return {row["id"] for event, row in rows if event.source_table == table and event.op == "c"}


def _check_references(
    event: ChangeEvent,
    row: dict[str, Any],
    entries: tuple[Set[str], Set[str]],
    accounts: tuple[Set[int], Set[int]],
) -> None:
    """C3, for one row. Of the entries and of the accounts: those known before this transaction, and
    its own. Two sets and not their union, which would copy all of silver's ids each time."""
    problem = None
    if event.source_table == "journal_lines":
        if not _known(row["entry_id"], entries):
            problem = f"entry {row['entry_id']} does not exist"
        elif not _known(row["account_id"], accounts):
            problem = f"account {row['account_id']} does not exist"
    elif event.source_table == "journal_entries":
        reversed_id = row["reverses_entry_id"]
        if reversed_id is None:
            if row["entry_type"] == "REVERSAL":
                problem = "it is a REVERSAL and names no entry"
        elif reversed_id == row["id"]:
            # Asked before the next question: the entry itself is among the known ones.
            problem = "it reverses itself"
        elif not _known(reversed_id, entries):
            problem = f"it reverses entry {reversed_id}, which does not exist"
    if problem is not None:
        raise ContractBroken("C3", f"{_name(event)}: {problem}")


def _known(identifier: Any, ids: tuple[Set[Any], Set[Any]]) -> bool:
    before, own = ids
    return identifier in before or identifier in own


def _name(event: ChangeEvent) -> str:
    return f"{event.source_table} {event.key}"
