"""Scenario 3 of SPEC.md: an unbalanced entry in the source.
Expected: run blocked, I1 and I6 fail, I7 and S2 pass; `main` unchanged; incident report written.
After `resolve`, the next run publishes."""

from __future__ import annotations

import json

from lake.applier.run_records import records
from lake.catalog import connect_catalog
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

    output = ledgerlake(fault_stack, "resolve", "--source-tx", str(source_tx), "--reason", "scenario 3")
    assert f"fault:unbalanced:{entry_id}" in output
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
