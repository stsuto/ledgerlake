"""Scenario 4 of SPEC.md: a malformed row, a journal line on an account that does not exist.
Expected: that source transaction quarantined on C3; the rest of the run published."""

from __future__ import annotations

import json

from lake.applier.run_records import records
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from source.seeder import faults
from tests.integration.pipeline import ledgerlake
from tests.scenarios.faults import (
    NAMES,
    accounts_of,
    assert_silver_is_the_source_without,
    failed_checks,
    quarantined_entries,
    source_tx_of,
    write_traffic,
)


def test_a_line_on_a_missing_account_is_quarantined_and_the_rest_is_published(
    fault_stack: StackSettings,
) -> None:
    catalog = connect_catalog(fault_stack.lake)
    write_traffic(fault_stack)
    entry_id = faults.inject(fault_stack.source, faults.MISSING_ACCOUNT)
    source_tx = source_tx_of(fault_stack, entry_id)
    write_traffic(fault_stack)

    output = ledgerlake(fault_stack, "run")

    assert f"quarantined source transaction {source_tx} (C3)" in output
    record = records(catalog, NAMES)[-1]
    assert record["state"] == "complete"
    assert failed_checks(record) == []
    assert json.loads(record["quarantined_source_txs"]) == [source_tx]
    degraded = set(json.loads(record["degraded_accounts"]))
    assert set(accounts_of(fault_stack, entry_id)) <= degraded
    assert -1 not in degraded
    assert_silver_is_the_source_without(fault_stack, catalog, quarantined_entries(fault_stack), degraded)

    # All of the transaction is in quarantine: the entry, its two lines and the one counter update.
    rows = catalog.load_table(NAMES.rejected_events).scan().to_arrow().to_pylist()
    mine = [row for row in rows if row["run_id"] == record["run_id"]]
    assert sorted((row["source_table"], row["op"]) for row in mine) == [
        ("accounts", "u"),
        ("journal_entries", "c"),
        ("journal_lines", "c"),
        ("journal_lines", "c"),
    ]
    assert {(row["source_tx_id"], row["rejected_by"]) for row in mine} == {(source_tx, "C3")}

    # The run after a quarantine publishes, and still accounts for it.
    write_traffic(fault_stack)
    ledgerlake(fault_stack, "run")
    later = records(catalog, NAMES)[-1]
    assert json.loads(later["quarantined_source_txs"]) == []
    assert set(json.loads(later["degraded_accounts"])) == degraded
