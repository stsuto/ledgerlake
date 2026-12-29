"""Scenario 3 of SPEC.md: an unbalanced entry in the source.
Expected: run blocked, I1 and I6 fail, I7 and S2 pass; `main` unchanged; incident report written.
After `resolve`, the next run publishes."""

from __future__ import annotations

import json

from lake.applier.resolve import resolutions
from lake.applier.run_records import records
from lake.catalog import connect_catalog
from lake.query import connect_lake, query
from lake.settings import StackSettings
from source.seeder import faults
from tests.integration.lakes import main_snapshots
from tests.integration.pipeline import ledgerlake
from tests.scenarios.faults import (
    NAMES,
    accounts_of,
    assert_silver_is_the_source_without,
    failed_checks,
    quarantined_entries,
    report_of,
    source_tx_of,
    write_traffic,
)


def test_an_unbalanced_entry_blocks_until_it_is_resolved(fault_stack: StackSettings) -> None:
    catalog = connect_catalog(fault_stack.lake)
    write_traffic(fault_stack)
    ledgerlake(fault_stack, "run")
    before = main_snapshots(catalog, NAMES)
    entry_id = faults.inject(fault_stack.source, faults.UNBALANCED)
    source_tx = source_tx_of(fault_stack, entry_id)
    write_traffic(fault_stack)

    # Blocked, and blocked again: nothing clears it by itself.
    for _ in range(2):
        output = ledgerlake(fault_stack, "run", exit_code=1)
        record = records(catalog, NAMES)[-1]
        assert record["state"] == "blocked"
        assert failed_checks(record) == ["I1", "I6"]
        assert {"I7", "S1", "S2"} <= json.loads(record["check_results"]).keys()  # they ran, and passed
        assert main_snapshots(catalog, NAMES) == before

    report = report_of(output)
    assert report["run_id"] == record["run_id"]
    assert {check["check"]: check["source_transactions"] for check in report["failed_checks"]} == {
        "I1": [source_tx],
        "I6": [source_tx],
    }
    assert all(check["resolvable"] for check in report["failed_checks"])

    # The command that shows what the transaction did. A person decides by these numbers.
    [suspect] = report["source_transactions_to_look_at"]
    with connect_lake(fault_stack.lake) as conn:
        shown = query(conn, suspect["show"].split('"')[1])
    rows = [[cell.strip() for cell in line.split("│")[1:-1]] for line in shown.splitlines() if "│" in line]
    column = {name: number for number, name in enumerate(rows[0])}
    lines = [row for row in rows if row[column["source_table"]] == "journal_lines"]
    assert [(row[column["side"]], row[column["amount"]]) for row in lines] == [
        ("DEBIT", "100"),
        ("CREDIT", "90"),
    ]
    # Both merchants were funded with 9710: one was debited 100, the other credited 90.
    updates = [row for row in rows if row[column["source_table"]] == "accounts"]
    assert [(row[column["old_balance"]], row[column["balance"]]) for row in updates] == [
        ("9710", "9610"),
        ("9710", "9800"),
    ]

    # Without --yes the command only shows the transaction: its key, its amounts and its balances.
    clear = ("resolve", "--source-tx", str(source_tx), "--reason", "scenario 3")
    output = ledgerlake(fault_stack, *clear)
    assert "Nothing was written" in output
    assert f"fault:unbalanced:{entry_id}" in output
    assert {"100", "90", "9710", "9610", "9800"} <= set(output.split())
    assert source_tx not in {resolved for resolved, _ in resolutions(catalog, NAMES)}

    output = ledgerlake(fault_stack, *clear, "--yes")
    assert f"fault:unbalanced:{entry_id}" in output
    assert source_tx in {resolved for resolved, _ in resolutions(catalog, NAMES)}
    assert main_snapshots(catalog, NAMES) == before  # `resolve` itself publishes nothing

    output = ledgerlake(fault_stack, "run")
    assert f"quarantined source transaction {source_tx} (resolve): scenario 3" in output
    record = records(catalog, NAMES)[-1]
    assert json.loads(record["quarantined_source_txs"]) == [source_tx]
    assert set(accounts_of(fault_stack, entry_id)) <= set(json.loads(record["degraded_accounts"]))
    assert_silver_is_the_source_without(
        fault_stack,
        catalog,
        quarantined_entries(fault_stack),
        set(json.loads(record["degraded_accounts"])),
    )

    # The transaction stays accounted for when a later run did not quarantine it itself.
    write_traffic(fault_stack)
    ledgerlake(fault_stack, "run")
    later = records(catalog, NAMES)[-1]
    assert json.loads(later["quarantined_source_txs"]) == []
    assert later["degraded_accounts"] == record["degraded_accounts"]
