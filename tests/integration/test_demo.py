"""`ledgerlake dev demo`, the whole of it, on a stack that is already there. That it also starts one
from nothing is what `dev up` is tested for.

On `fault_stack`, because the demo puts two source transactions into quarantine."""

from __future__ import annotations

import re

from lake.applier.resolve import resolutions
from lake.applier.run_records import records
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from source.seeder import faults
from tests.integration.pipeline import ledgerlake
from tests.scenarios.faults import (
    NAMES,
    assert_silver_is_the_source_without,
    degraded_accounts,
    quarantined_entries,
    source_tx_of,
)

SCENARIOS = [f"Scenario {number}" for number in range(1, 6)]


def headings(output: str) -> list[str]:
    return re.findall(r"^=== (Scenario \d)", output, re.MULTILINE)


def test_the_demo_plays_the_five_scenarios(fault_stack: StackSettings) -> None:
    catalog = connect_catalog(fault_stack.lake)
    before = len(records(catalog, NAMES)), len(resolutions(catalog, NAMES))

    output = ledgerlake(fault_stack, "dev", "demo")

    assert headings(output) == SCENARIOS
    # What it left behind, looked at without its own eyes: one blocked run, one resolution, and
    # silver that equals the source except for the quarantine.
    new = records(catalog, NAMES)[before[0] :]
    assert [row["state"] for row in new].count("blocked") == 1
    assert new[-1]["state"] == "complete"
    assert len(resolutions(catalog, NAMES)) == before[1] + 1
    assert_silver_is_the_source_without(
        fault_stack, catalog, quarantined_entries(fault_stack), degraded_accounts(catalog)
    )


def test_the_demo_stops_when_something_is_not_as_expected(fault_stack: StackSettings) -> None:
    """A demo that goes on after a failure would show a success that did not happen."""
    entry_id = faults.inject(fault_stack.source, faults.UNBALANCED)

    output = ledgerlake(fault_stack, "dev", "demo", exit_code=1)

    assert headings(output) == SCENARIOS[:1]
    assert "demo stopped: " in output
    assert "dev down" in output
    assert "Traceback" not in output
    # Leave the stack as the other tests expect it.
    source_tx = str(source_tx_of(fault_stack, entry_id))
    ledgerlake(fault_stack, "resolve", "--source-tx", source_tx, "--reason", "test", "--yes")
    ledgerlake(fault_stack, "run")
