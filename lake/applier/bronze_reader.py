"""Read from bronze what a run may have to apply."""

from __future__ import annotations

from typing import Any

from pyiceberg.catalog import Catalog

from lake.applier.assembly import ChangeEvent, ReusedTransactionId, change_event, end_of
from lake.bronze.envelope import MARKER_TABLE
from lake.tables import LakeNames

END_MARKERS = f"source_table = '{MARKER_TABLE}' AND op = 'END'"
COLUMNS = ("source_table", "op", "lsn", "source_tx_id", "key", "before", "after")


def end_marker(catalog: Catalog, names: LakeNames, source_tx_id: int, cursor: int) -> dict[str, Any] | None:
    """The END marker of a source transaction above the cursor, or None while bronze does not have it."""
    # Above the cursor: an older transaction can have had the same id.
    scan = catalog.load_table(names.bronze_events).scan(
        f"{END_MARKERS} AND source_tx_id = {source_tx_id} AND lsn > {cursor}",
        selected_fields=("lsn", "source_ts"),
    )
    # Debezium can send the marker twice. Both say the same, unless they are of two transactions: then
    # a run could take the older one for its own checkpoint, and `resolve` could clear the wrong one.
    markers: dict[int, dict[str, Any]] = {row["lsn"]: row for row in scan.to_arrow().to_pylist()}
    if len(markers) > 1:
        raise ReusedTransactionId(source_tx_id, markers)
    return next(iter(markers.values()), None)


def pending_rows(
    catalog: Catalog, names: LakeNames, cursor: int, last_lsn: int | None = None
) -> list[dict[str, Any]]:
    """The END markers above the cursor, up to and including the one at `last_lsn` if it is given,
    and everything else in bronze with one of their transaction ids: the change events, and the END
    markers at or below the cursor, by which `assemble` tells the events of an older transaction apart.

    The events are chosen by transaction id and not by LSN. Source transactions overlap, so a
    transaction that commits after the cursor can have events that lie before it.
    """
    table = catalog.load_table(names.bronze_events)
    snapshot = table.current_snapshot()
    if snapshot is None:
        return []

    def read(row_filter: str) -> list[dict[str, Any]]:
        # All reads use one snapshot. The bronze writer may commit in between, and a run must
        # not see markers of one moment with events of another.
        scan = table.scan(row_filter, selected_fields=COLUMNS, snapshot_id=snapshot.snapshot_id)
        rows: list[dict[str, Any]] = scan.to_arrow().to_pylist()
        return rows

    up_to_last = "" if last_lsn is None else f" AND lsn <= {last_lsn}"
    markers = read(f"{END_MARKERS} AND lsn > {cursor}{up_to_last}")
    if not markers:
        return []
    wanted = {marker["source_tx_id"] for marker in markers}
    # The range lets Iceberg skip old data files; the set then picks the exact transactions.
    in_range = f"source_tx_id >= {min(wanted)} AND source_tx_id <= {max(wanted)}"
    earlier = read(f"{END_MARKERS} AND lsn <= {cursor} AND {in_range}")
    events = read(f"source_table != '{MARKER_TABLE}' AND {in_range}")
    return markers + [row for row in (*earlier, *events) if row["source_tx_id"] in wanted]


def events_of(catalog: Catalog, names: LakeNames, source_tx_id: int, end_lsn: int) -> list[ChangeEvent]:
    """The distinct change events of the source transaction whose END marker is at `end_lsn`."""
    scan = catalog.load_table(names.bronze_events).scan(
        f"source_tx_id = {source_tx_id}", selected_fields=COLUMNS
    )
    rows = scan.to_arrow().to_pylist()
    ends = {row["lsn"] for row in rows if (row["source_table"], row["op"]) == (MARKER_TABLE, "END")}
    changes = [row for row in rows if row["source_table"] != MARKER_TABLE]
    events = [change_event(row) for row in changes if end_of(row["lsn"], ends) == end_lsn]
    return list({(event.source_table, event.key, event.lsn): event for event in events}.values())


def has_snapshot_reads(catalog: Catalog, names: LakeNames) -> bool:
    """Whether bronze holds an event that Debezium read from a table and not from the change
    stream (`op` = r). Such an event belongs to no source transaction, so assembly would never
    see it; it means that Debezium runs with the wrong snapshot mode."""
    scan = catalog.load_table(names.bronze_events).scan("op = 'r'", selected_fields=("op",), limit=1)
    return bool(scan.to_arrow().num_rows)
