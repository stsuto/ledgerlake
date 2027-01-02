"""`ledgerlake resolve`: clear a source transaction that blocks every run.

It changes no silver table. It appends one row that says "do not apply this one, and here is why", and the
next run moves the transaction to quarantine. Bronze still has it.

A resolution cannot be taken back, so the command writes only with `--yes`. Without it, the same
function runs with `write=False`: a person sees the transaction, or the refusal, before anything counts.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime

from pyiceberg.catalog import Catalog

from lake.applier.bronze_reader import end_marker, events_of
from lake.applier.lock import run_lock
from lake.applier.run_records import latest_cursor, unfinished_publishes
from lake.tables import RESOLUTIONS, LakeNames, arrow_table
from source.connection import SourceSettings


class ResolveRefused(Exception):
    """Nothing was written."""


@dataclass(frozen=True)
class Resolution:
    source_tx_id: int
    end_lsn: int  # of its END marker: an older transaction can have had the same id
    # What the transaction holds, for example {"journal_lines c": 2}. A person who mistyped the id
    # sees it here.
    changes: dict[str, int]
    business_keys: list[str]


def resolve(
    catalog: Catalog,
    names: LakeNames,
    source: SourceSettings,
    source_tx_id: int,
    reason: str,
    *,
    write: bool = True,
) -> Resolution:
    """Refuses while a run is active (`AnotherRunIsActive`): it could publish the transaction, and
    move the cursor past it, between the look and the write below. Also while two transactions with
    this id are waiting (`ReusedTransactionId`).

    With `write=False` it refuses in the same cases and writes nothing."""
    if not reason.strip():
        raise ResolveRefused("a reason is needed: it is all that later explains the missing entry")
    with run_lock(source):
        if unfinished_publishes(catalog, names):
            # The transaction can be in that publish, and the cursor does not say so yet.
            raise ResolveRefused("a run died while it published. Run `ledgerlake run` first, to finish that.")
        marker = end_marker(catalog, names, source_tx_id, latest_cursor(catalog, names))
        if marker is None:
            raise ResolveRefused(
                f"source transaction {source_tx_id} is not waiting to be applied: bronze has no END "
                "marker for it above the cursor. Check the id in the incident report."
            )
        if (source_tx_id, marker["lsn"]) in resolutions(catalog, names):
            raise ResolveRefused(f"source transaction {source_tx_id} is resolved already")
        if write:
            row = {
                "source_tx_id": source_tx_id,
                "end_lsn": marker["lsn"],
                "reason": reason,
                "resolved_at": datetime.now(UTC),
            }
            catalog.load_table(names.resolutions).append(arrow_table(RESOLUTIONS, [row]))
    events = events_of(catalog, names, source_tx_id, marker["lsn"])
    keys = [event.after["business_key"] for event in events if event.after and "business_key" in event.after]
    changes = Counter(f"{event.source_table} {event.op}" for event in events)
    return Resolution(source_tx_id, marker["lsn"], dict(changes), keys)


def resolutions(catalog: Catalog, names: LakeNames) -> dict[tuple[int, int], str]:
    """The reason of every resolved source transaction, by its id and the LSN of its END marker."""
    rows = catalog.load_table(names.resolutions).scan().to_arrow().to_pylist()
    return {(row["source_tx_id"], row["end_lsn"]): row["reason"] for row in rows}
