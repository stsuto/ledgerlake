"""Scenario 8 of SPEC.md: somebody changes the type of `amount_minor` in the source.
Expected: run blocked on C5 before it reads bronze; `main` unchanged; the report says that `resolve`
cannot clear it. Once the type is put back, the next run publishes; the entry that the fault wrote is in
quarantine on C2, and S1 passes."""

from __future__ import annotations

import json
import uuid
from collections import Counter
from typing import Any

from pyiceberg.catalog import Catalog

from lake.applier.run_records import records
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from tests.integration.lakes import main_snapshots
from tests.integration.pipeline import ledgerlake, source_rows
from tests.scenarios.faults import (
    NAMES,
    accounts_of,
    assert_silver_is_the_source_without,
    degraded_accounts,
    failed_checks,
    quarantined_entries,
    report_of,
    source_tx_of,
    write_traffic,
)


def line_events_after(catalog: Catalog, lsn: int) -> list[dict[str, Any]]:
    """The distinct changes of journal lines in bronze after this position."""
    rows = catalog.load_table(NAMES.bronze_events).scan(f"source_table = 'journal_lines' AND lsn > {lsn}")
    found = {(row["key"], row["lsn"]): row for row in rows.to_arrow().to_pylist()}
    return list(found.values())


def test_a_changed_type_blocks_until_it_is_put_back(fault_stack: StackSettings) -> None:
    catalog = connect_catalog(fault_stack.lake)
    write_traffic(fault_stack)
    ledgerlake(fault_stack, "run")
    published = records(catalog, NAMES)[-1]
    before = main_snapshots(catalog, NAMES)
    degraded_before = degraded_accounts(catalog)
    lines_before = {row["id"] for row in source_rows(fault_stack, "journal_lines")}

    try:
        entry_id = uuid.UUID(ledgerlake(fault_stack, "dev", "fault", "change-type").split()[-1])
        # Blocked, and blocked again: nothing clears it by itself.
        for _ in range(2):
            output = ledgerlake(fault_stack, "run", exit_code=1)
            record = records(catalog, NAMES)[-1]
            assert record["state"] == "blocked"
            assert failed_checks(record) == ["C5"]
            assert json.loads(record["check_results"]).keys() == {"C5"}  # nothing else was looked at
            assert record["checkpoint_id"] is None
            assert record["cursor_lsn"] == published["cursor_lsn"]
            assert main_snapshots(catalog, NAMES) == before
    finally:
        # Also if something went wrong: every later run on this stack would be blocked.
        ledgerlake(fault_stack, "dev", "fault", "restore-type")

    report = report_of(output)
    assert report["read_up_to_lsn"] is None
    assert report["source_transactions_to_look_at"] == []
    [check] = report["failed_checks"]
    assert (check["resolvable"], check["can_resolve"], check["resolve_commands"]) == (False, "no", [])
    [column] = [found["row"] for found in check["offending"]]
    assert (column["table_name"], column["column_name"]) == ("journal_lines", "amount_minor")
    assert (column["expected"], column["found"]) == ("bigint NOT NULL", "numeric NOT NULL")

    write_traffic(fault_stack)
    output = ledgerlake(fault_stack, "run")

    source_tx = source_tx_of(fault_stack, entry_id)
    [quarantined] = [line for line in output.splitlines() if "quarantined source transaction" in line]
    assert f"source transaction {source_tx} (C2): journal_lines" in quarantined
    assert "amount_minor is '100.00'" in quarantined
    record = records(catalog, NAMES)[-1]
    assert record["state"] == "complete"
    assert json.loads(record["check_results"])["S1"] == []  # it ran, and passed
    assert failed_checks(record) == []
    assert json.loads(record["quarantined_source_txs"]) == [source_tx]
    # The two merchants of the fault, and no platform account.
    touched = set(accounts_of(fault_stack, entry_id))
    assert len(touched) == 2
    assert not touched & degraded_before
    assert degraded_accounts(catalog) == degraded_before | touched
    assert_silver_is_the_source_without(
        fault_stack, catalog, quarantined_entries(fault_stack), degraded_accounts(catalog)
    )

    # Postgres rewrote the table twice, and change capture sent none of it: since the run before the
    # fault, there is one insert for each new line and nothing else.
    events = line_events_after(catalog, published["cursor_lsn"])
    new_lines = {row["id"] for row in source_rows(fault_stack, "journal_lines")} - lines_before
    assert {event["op"] for event in events} == {"c"}
    assert Counter(json.loads(event["after"])["id"] for event in events) == Counter(new_lines)

    # The transaction stays accounted for when a later run did not quarantine it itself.
    write_traffic(fault_stack)
    ledgerlake(fault_stack, "run")
    later = records(catalog, NAMES)[-1]
    assert json.loads(later["quarantined_source_txs"]) == []
    assert later["degraded_accounts"] == record["degraded_accounts"]
