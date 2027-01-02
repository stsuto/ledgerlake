"""Put the change events in bronze back together into whole source transactions.

Bronze holds the events of five topics in the order they arrived. That is not the order in which
Postgres committed them, the rows of one transaction are spread over several topics, and Debezium
can send an event twice. Only a transaction's END marker says where the transaction stands in
commit order (its LSN) and how many events belong to it.
"""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

from lake.bronze.envelope import MARKER_TABLE


class UnsupportedChange(Exception):
    """A change that silver cannot take. The run must stop: skipping it would lose it silently."""

    def __init__(self, source_tx_id: int, reason: str) -> None:
        super().__init__(f"source transaction {source_tx_id}: {reason}")
        self.source_tx_id = source_tx_id
        self.reason = reason


class ReusedTransactionId(Exception):
    """Two source transactions above the cursor have the same id. Nothing may be applied: the checks and
    the incident report take an id for one transaction."""

    def __init__(self, source_tx_id: int, end_lsns: Iterable[int]) -> None:
        ends = " and ".join(map(str, sorted(end_lsns)))
        super().__init__(
            f"two source transactions that are not applied yet have the id {source_tx_id}; they end at "
            f"LSN {ends}. Postgres uses an id again only after 2^32 "
            "transactions, and no run can go on from here."
        )
        self.source_tx_id = source_tx_id


@dataclass(frozen=True)
class ChangeEvent:
    source_table: str
    op: str  # c, u, d, t (truncate) or r (snapshot read)
    lsn: int
    source_tx_id: int
    key: str | None  # none on a truncate
    before: dict[str, Any] | None
    after: dict[str, Any] | None


@dataclass(frozen=True)
class SourceTransaction:
    source_tx_id: int
    end_lsn: int  # the run's cursor once this transaction is applied
    events: tuple[ChangeEvent, ...]  # distinct, in LSN order


def assemble(rows: Iterable[Mapping[str, Any]], cursor: int) -> list[SourceTransaction]:
    """The longest unbroken sequence of complete transactions after `cursor`, in commit order.

    `rows` are rows of `bronze.cdc_events`: at least the END markers above the cursor, every earlier
    END marker with one of their transaction ids, and every event with one of these ids, in any order
    and with any repetition. One thing about them matters: if an END marker is there, so is every
    earlier one. The transaction topic has one partition and the bronze writer reads it in order, so
    this always holds. Nothing here could notice a missing marker, and the cursor would pass its
    transaction by.
    """
    end_markers: dict[int, Mapping[str, Any]] = {}  # by LSN, so a marker sent twice counts once
    ends: dict[int, set[int]] = defaultdict(set)  # by transaction id: the LSN of each END marker
    changes: list[Mapping[str, Any]] = []
    for row in rows:
        if row["source_table"] != MARKER_TABLE:
            changes.append(row)
        # BEGIN markers are not used: Debezium can write a second one after a restart.
        elif row["op"] == "END":
            ends[row["source_tx_id"]].add(row["lsn"])
            if row["lsn"] > cursor:
                end_markers[row["lsn"]] = row
    for source_tx_id, lsns in ends.items():
        if len(pending := [lsn for lsn in lsns if lsn > cursor]) > 1:
            raise ReusedTransactionId(source_tx_id, pending)

    # A change is chosen by the END marker it belongs to, never by comparing its LSN with the cursor. A
    # transaction that commits after the cursor can have written rows before it, and those rows
    # would be lost. By END marker, each has the events that identify a change in the source, so an
    # event sent twice is held once. Counted twice, it would stand in for a missing one and the
    # transaction would be applied in part.
    events: dict[int, dict[tuple[str, str | None, int], ChangeEvent]] = defaultdict(dict)
    for row in changes:
        end_lsn = end_of(row["lsn"], ends[row["source_tx_id"]])
        if end_lsn is not None and end_lsn > cursor:
            events[end_lsn][row["source_table"], row["key"], row["lsn"]] = change_event(row)

    transactions: list[SourceTransaction] = []
    for end_lsn, marker in sorted(end_markers.items()):
        source_tx_id = marker["source_tx_id"]
        found = events[end_lsn].values()
        expected = json.loads(marker["after"])["event_count"]
        if len(found) > expected:
            raise ValueError(
                f"source transaction {source_tx_id} has {len(found)} distinct events in bronze, "
                f"but its END marker counts {expected}"
            )
        if len(found) < expected:
            # Stop, do not skip. A later transaction can build on this one, and the cursor is a
            # single number: once past this transaction, no run would ever look at it again.
            break
        transactions.append(SourceTransaction(source_tx_id, end_lsn, tuple(sorted(found, key=_position))))
    return transactions


def end_of(event_lsn: int, end_lsns: Iterable[int]) -> int | None:
    """The END marker that an event belongs to: of those with its transaction id, the first one that is not
    before the event. None if that marker has not arrived.

    The id alone is not enough. Postgres uses its ids again after 2^32 transactions, and bronze then has
    an older source transaction with the same id. Its events would be counted to the new one. The
    queries of the incident report have the same rule in SQL (`belongs_to` in lake/audit/reproduce.py).
    """
    return min((lsn for lsn in end_lsns if lsn >= event_lsn), default=None)


def change_event(row: Mapping[str, Any]) -> ChangeEvent:
    """A row of `bronze.cdc_events`, or of `quarantine.rejected_events`, which has the same columns."""
    return ChangeEvent(
        source_table=row["source_table"],
        op=row["op"],
        lsn=row["lsn"],
        source_tx_id=row["source_tx_id"],
        key=row["key"],
        before=_image(row["before"]),
        after=_image(row["after"]),
    )


def _image(text: str | None) -> dict[str, Any] | None:
    if text is None:
        return None
    image: dict[str, Any] = json.loads(text)
    return image


def image_text(image: dict[str, Any] | None) -> str | None:
    """The other way round: a row image as the JSON text that the lake tables hold."""
    return None if image is None else json.dumps(image, ensure_ascii=False)


def _position(event: ChangeEvent) -> tuple[int, str, str]:
    # One WAL record can hold several rows, which then share an LSN. Table and key settle their
    # order, so that the order of arrival never shows in the result.
    return (event.lsn, event.source_table, event.key or "")
