"""What the scenarios with a fault in Postgres share. They run on `fault_stack`."""

from __future__ import annotations

import json
import uuid
from pathlib import Path
from typing import Any

from pyiceberg.catalog import Catalog

from lake.applier.run_records import records
from lake.settings import StackSettings
from lake.tables import LakeNames
from source.connection import APP, connect
from source.seeder import faults
from source.seeder.traffic import plan_traffic, run_traffic
from tests.integration.lakes import published
from tests.integration.pipeline import source_rows

NAMES = LakeNames()


def write_traffic(settings: StackSettings) -> None:
    # A new seed each time: the same one gives the same business keys, which the source refuses.
    seed = uuid.uuid4().int % 2**32
    assert run_traffic(settings.source, plan_traffic(seed, operations_per_connection=5, merchants=2)).posted


def source_tx_of(settings: StackSettings, entry_id: uuid.UUID) -> int:
    """The transaction id under which Postgres stored the entry. Asked there and not in the lake."""
    with connect(settings.source, APP) as conn:
        row = conn.execute(
            "SELECT xmin::text::bigint FROM journal_entries WHERE id = %s", (entry_id,)
        ).fetchone()
    assert row is not None
    return int(row[0])


def accounts_of(settings: StackSettings, entry_id: uuid.UUID) -> list[int]:
    """The accounts that exist and that the entry has a line on."""
    with connect(settings.source, APP) as conn:
        rows = conn.execute(
            "SELECT DISTINCT a.id FROM journal_lines l JOIN accounts a ON a.id = l.account_id "
            "WHERE l.entry_id = %s ORDER BY a.id",
            (entry_id,),
        ).fetchall()
    return [row[0] for row in rows]


def failed_checks(record: dict[str, Any]) -> list[str]:
    return [check for check, offending in json.loads(record["check_results"]).items() if offending]


def report_of(output: str) -> dict[str, Any]:
    """The JSON next to the incident report that `ledgerlake run` named."""
    [line] = [line for line in output.splitlines() if "incident report: " in line]
    path = Path(line.split("incident report: ")[1])
    assert path.is_file()
    report: dict[str, Any] = json.loads(path.with_suffix(".json").read_text(encoding="utf-8"))
    return report


def assert_silver_is_the_source_without(
    settings: StackSettings, catalog: Catalog, quarantined: set[str], degraded: set[int]
) -> None:
    """Row for row, except the entries in quarantine, and the lines whose delete is in quarantine: those
    silver still has. An account that they touch differs for good."""

    def without(rows: list[dict[str, Any]], column: str, left_out: set[Any]) -> list[dict[str, Any]]:
        return [row for row in rows if row[column] not in left_out]

    assert published(catalog, NAMES.silver_entries) == without(
        source_rows(settings, "journal_entries"), "id", quarantined
    )
    lines = published(catalog, NAMES.silver_lines)
    in_source = without(source_rows(settings, "journal_lines"), "entry_id", quarantined)
    deleted = [line for line in lines if line["id"] not in {row["id"] for row in in_source}]
    assert without(lines, "id", {line["id"] for line in deleted}) == in_source
    assert_deleted_by_the_fault(settings, in_source, deleted)
    assert without(published(catalog, NAMES.silver_accounts), "id", degraded) == without(
        source_rows(settings, "accounts"), "id", degraded
    )


def assert_deleted_by_the_fault(
    settings: StackSettings, in_source: list[dict[str, Any]], deleted: list[dict[str, Any]]
) -> None:
    """`deleted` are the lines that silver has and the source lacks. They have to be the lines that
    `delete-line` took away, one of each of its entries. What such a line was can be told from the one
    that is left: the entry was balanced."""
    entries = fault_entries(settings, True)
    left = {line["entry_id"]: line for line in in_source if line["entry_id"] in entries}
    assert sorted(line["entry_id"] for line in deleted) == sorted(left)
    for line in deleted:
        other = left[line["entry_id"]]
        assert line["amount_minor"] == other["amount_minor"]
        assert (line["line_no"], line["side"]) == (1, "DEBIT")
        assert (other["line_no"], other["side"]) == (2, "CREDIT")


def fault_entries(settings: StackSettings, delete_line: bool) -> set[str]:
    """The entries of `delete-line` that any scenario has written so far, or those of all other faults."""
    return {
        row["id"]
        for row in source_rows(settings, "journal_entries")
        if row["business_key"].startswith("fault:")
        and row["business_key"].startswith(f"fault:{faults.DELETE_LINE}:") is delete_line
    }


def quarantined_entries(settings: StackSettings) -> set[str]:
    """Every fault that any scenario has written so far ends in quarantine, except that of `delete-line`:
    its entry is sound and published, and only the delete is in quarantine."""
    return fault_entries(settings, False)


def degraded_accounts(catalog: Catalog) -> set[int]:
    """The accounts that the latest run names as degraded."""
    return set(json.loads(records(catalog, NAMES)[-1]["degraded_accounts"]))
