"""Turn whole source transactions into the rows a run writes to the three silver tables."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from lake.applier.assembly import ChangeEvent, SourceTransaction, UnsupportedChange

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
            image = _new_image(event)
            try:
                if event.source_table == "accounts":
                    account = _account(image)
                    accounts[account["id"]] = account
                elif event.source_table == "journal_entries":
                    entries.append(_entry(image))
                elif event.source_table == "journal_lines":
                    lines.append(_line(image))
                # A row of source_checkpoints is not ledger data and has no silver table.
            except (KeyError, TypeError, ValueError) as error:
                # Name the transaction, so that a person can find the row that stopped the run.
                raise UnsupportedChange(
                    event.source_tx_id,
                    f"{event.source_table} {event.key} does not fit its silver table: {error!r}",
                ) from error
    return SilverRows(accounts=list(accounts.values()), entries=entries, lines=lines)


def _new_image(event: ChangeEvent) -> dict[str, Any]:
    if event.op not in SUPPORTED_OPS.get(event.source_table, ()):
        raise UnsupportedChange(event.source_tx_id, f"op {event.op!r} on table {event.source_table!r}")
    if event.after is None:
        raise UnsupportedChange(event.source_tx_id, f"{event.source_table} {event.key} has no new row image")
    return event.after


# The columns are named one by one, so a column that is new in the source does not reach silver
# before its table has it.


def _account(image: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "id": _integer(image, "id"),
        "code": image["code"],
        "merchant_id": image["merchant_id"],
        "currency": image["currency"],
        "normal_side": image["normal_side"],
        "allow_negative": image["allow_negative"],
        "balance_minor": _integer(image, "balance_minor"),
        "held_minor": _integer(image, "held_minor"),
        "version": _integer(image, "version"),
        "created_at": _timestamp(image, "created_at"),
    }


def _entry(image: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "id": image["id"],
        "entry_type": image["entry_type"],
        "business_key": image["business_key"],
        "currency": image["currency"],
        "reverses_entry_id": image["reverses_entry_id"],
        "metadata": image["metadata"],  # Debezium sends jsonb as text, and silver keeps it as text
        "created_at": _timestamp(image, "created_at"),
    }


def _line(image: Mapping[str, Any]) -> dict[str, Any]:
    return {
        "id": _integer(image, "id"),
        "entry_id": image["entry_id"],
        "line_no": _integer(image, "line_no"),
        "account_id": _integer(image, "account_id"),
        "side": image["side"],
        "amount_minor": _integer(image, "amount_minor"),
    }


def _integer(image: Mapping[str, Any], column: str) -> int:
    value = image[column]
    # Without this check PyArrow would store an amount of 1.5 as 1 and raise no error.
    # `type(...) is`, not isinstance, because True is an instance of int.
    if type(value) is not int:
        raise TypeError(f"{column} is {value!r}, not an integer")
    return value


def _timestamp(image: Mapping[str, Any], column: str) -> datetime:
    value = datetime.fromisoformat(image[column])
    # Without an offset it would be stored as UTC, whatever it was meant to be.
    if value.tzinfo is None:
        raise ValueError(f"{column} is {image[column]!r}, without a time zone")
    return value
