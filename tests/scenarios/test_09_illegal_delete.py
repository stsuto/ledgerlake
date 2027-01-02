"""Scenario 9 of SPEC.md: a journal line is deleted in the source.
Expected: run blocked on C4; `main` unchanged. After `resolve`, the next run publishes; silver still has
the line, and the account of the line is degraded."""

from __future__ import annotations

import json
import uuid
from typing import Any

import pytest
from pyiceberg.catalog import Catalog

from lake import demo
from lake.applier.run_records import records
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from source.connection import APP, connect
from source.seeder import faults
from source.seeder.posting import load_platform_accounts
from tests.integration.lakes import main_snapshots, published
from tests.integration.pipeline import ledgerlake, source_rows
from tests.scenarios.faults import (
    NAMES,
    assert_silver_is_the_source_without,
    degraded_accounts,
    failed_checks,
    quarantined_entries,
    report_of,
    write_traffic,
)


def delete_a_line(settings: StackSettings) -> str:
    """The fault as a person injects it: the entry and the delete, one right after the other."""
    return ledgerlake(settings, "dev", "fault", "delete-line").split()[-1]


def delete_a_published_line(settings: StackSettings) -> str:
    """The same two transactions, with a run in between that publishes the entry."""
    with connect(settings.source, APP) as app, connect(settings.source, settings.source.superuser) as root:
        platform = load_platform_accounts(app)["EUR"]
        first = faults.open_fault_merchant(app, platform, 10_000)
        second = faults.open_fault_merchant(app, platform, 10_000)
        entry_id = faults.post_balanced_entry(app, faults.DELETE_LINE, "EUR", first, second, 400)
        ledgerlake(settings, "run")
        faults.delete_line(root, entry_id)
    return str(entry_id)


def lines_of(rows: list[dict[str, Any]], entry_id: str) -> list[dict[str, Any]]:
    return [row for row in rows if row["entry_id"] == entry_id]


def deleting_transaction(catalog: Catalog, line_id: int) -> int:
    """The source transaction that deleted the line, as bronze has it."""
    rows = catalog.load_table(NAMES.bronze_events).scan("op = 'd'").to_arrow().to_pylist()
    [source_tx] = {row["source_tx_id"] for row in rows if json.loads(row["before"])["id"] == line_id}
    return int(source_tx)


@pytest.mark.parametrize("published_before", [False, True], ids=["new line", "published line"])
def test_a_deleted_line_blocks_until_the_delete_is_resolved(
    fault_stack: StackSettings, published_before: bool
) -> None:
    catalog = connect_catalog(fault_stack.lake)
    write_traffic(fault_stack)
    ledgerlake(fault_stack, "run")
    degraded_before = degraded_accounts(catalog)

    entry_id = delete_a_published_line(fault_stack) if published_before else delete_a_line(fault_stack)
    uuid.UUID(entry_id)
    assert len(lines_of(source_rows(fault_stack, "journal_lines"), entry_id)) == 1
    in_silver = lines_of(published(catalog, NAMES.silver_lines), entry_id)
    assert len(in_silver) == (2 if published_before else 0)
    before = main_snapshots(catalog, NAMES)
    write_traffic(fault_stack)

    # Blocked, and blocked again: nothing clears it by itself.
    for _ in range(2):
        output = ledgerlake(fault_stack, "run", exit_code=1)
        record = records(catalog, NAMES)[-1]
        assert record["state"] == "blocked"
        assert failed_checks(record) == ["C4"]
        assert main_snapshots(catalog, NAMES) == before

    report = report_of(output)
    [check] = report["failed_checks"]
    assert check["resolvable"]
    [suspect] = report["source_transactions_to_look_at"]
    source_tx = suspect["source_tx_id"]
    [offending] = check["offending"]
    assert offending["row"]["problem"] == "op d is not allowed on journal_lines"

    clear = ("resolve", "--source-tx", str(source_tx), "--reason", "scenario 9")
    output = ledgerlake(fault_stack, *clear)
    assert "Nothing was written" in output
    assert "journal_lines d" in output
    ledgerlake(fault_stack, *clear, "--yes")
    assert main_snapshots(catalog, NAMES) == before

    output = ledgerlake(fault_stack, "run")
    assert f"quarantined source transaction {source_tx} (resolve): scenario 9" in output
    record = records(catalog, NAMES)[-1]
    assert record["state"] == "complete"
    assert json.loads(record["quarantined_source_txs"]) == [source_tx]
    # Silver still has both lines. Only the account of the one that the source has lost is degraded.
    [left] = lines_of(source_rows(fault_stack, "journal_lines"), entry_id)
    in_silver = lines_of(published(catalog, NAMES.silver_lines), entry_id)
    [line] = [row for row in in_silver if row["id"] != left["id"]]
    assert left in in_silver
    assert source_tx == deleting_transaction(catalog, line["id"])
    assert degraded_accounts(catalog) == degraded_before | {line["account_id"]}
    assert_silver_is_the_source_without(
        fault_stack, catalog, quarantined_entries(fault_stack), degraded_accounts(catalog)
    )

    # The demo compares the two in its own way, and can be played on a stack that has seen a delete.
    demo.silver_is_the_source(fault_stack, catalog)

    # The delete stays accounted for when a later run did not quarantine it itself.
    write_traffic(fault_stack)
    ledgerlake(fault_stack, "run")
    later = records(catalog, NAMES)[-1]
    assert json.loads(later["quarantined_source_txs"]) == []
    assert later["degraded_accounts"] == record["degraded_accounts"]
