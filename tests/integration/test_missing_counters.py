"""The third fault in Postgres, which the database accepts: a balanced entry whose account counters
were not updated. ADR-0002 promises that I7 names its source transaction, so that `resolve` can
clear it."""

from __future__ import annotations

import json

from lake.applier.run_records import records
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from source.seeder import faults
from tests.integration.pipeline import ledgerlake
from tests.scenarios.faults import NAMES, failed_checks, report_of, source_tx_of, write_traffic


def test_missing_counter_updates_block_the_run_and_can_be_resolved(fault_stack: StackSettings) -> None:
    catalog = connect_catalog(fault_stack.lake)
    write_traffic(fault_stack)
    entry_id = faults.inject(fault_stack.source, faults.MISSING_COUNTERS)
    source_tx = source_tx_of(fault_stack, entry_id)

    report = report_of(ledgerlake(fault_stack, "run", exit_code=1))

    record = records(catalog, NAMES)[-1]
    assert failed_checks(record) == ["I7", "S2"]
    offending = json.loads(record["check_results"])["I7"]
    assert {row["source_tx_id"] for row in offending} == {source_tx}
    # S2 is only a consequence, and the report says that `resolve` clears it too.
    assert {check["check"]: check["resolvable"] for check in report["failed_checks"]} == {
        "I7": True,
        "S2": True,
    }

    clear = ("resolve", "--source-tx", str(source_tx), "--reason", "counters missing", "--yes")
    ledgerlake(fault_stack, *clear)
    ledgerlake(fault_stack, "run")
    assert json.loads(records(catalog, NAMES)[-1]["quarantined_source_txs"]) == [source_tx]
