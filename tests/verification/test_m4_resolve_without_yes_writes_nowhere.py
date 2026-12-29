"""Milestone 4: "`resolve` writes nothing without `--yes`" (SPEC.md, "Blocked runs and quarantine").

The builder's tests look at `ops.resolutions`. "Nothing" is more than that table: this test looks at
every table of the lake and at the four captured tables of the source, on the real pipeline and
through the command itself. It also holds `--yes` to what ADR-0014 says of it: one row in
`ops.resolutions`, and nothing else.

On `fault_stack`, because the transaction ends in quarantine.
"""

from __future__ import annotations

from pyiceberg.catalog import Catalog

from lake.applier.lock import run_lock
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from source.connection import RUN, connect
from source.seeder import faults
from tests.integration.pipeline import ledgerlake
from tests.scenarios.faults import NAMES, source_tx_of

CAPTURED = ("accounts", "journal_entries", "journal_lines", "source_checkpoints")


def what_is_stored(settings: StackSettings, catalog: Catalog) -> dict[str, object]:
    """The metadata file of every table in the catalog, whatever its name: any commit to a table
    gives it a new one. And how many rows each captured table of the source has."""
    stored: dict[str, object] = {}
    for namespace in sorted(catalog.list_namespaces()):
        for table in sorted(catalog.list_tables(namespace)):
            stored[".".join(table)] = catalog.load_table(table).metadata_location
    with connect(settings.source, RUN) as conn:
        for name in CAPTURED:
            row = conn.execute(f"SELECT count(*) FROM {name}".encode()).fetchone()
            assert row is not None
            stored[f"rows of {name}"] = row[0]
    return stored


def test_resolve_without_yes_changes_no_table_and_with_yes_only_one(fault_stack: StackSettings) -> None:
    catalog = connect_catalog(fault_stack.lake)
    entry_id = faults.inject(fault_stack.source, faults.UNBALANCED)
    ledgerlake(fault_stack, "run", exit_code=1)
    waiting = str(source_tx_of(fault_stack, entry_id))
    before = what_is_stored(fault_stack, catalog)
    assert NAMES.resolutions in before

    try:
        # It shows the transaction, and says so with exit code 0.
        output = ledgerlake(fault_stack, "resolve", "--source-tx", waiting, "--reason", "only looking")
        assert f"fault:unbalanced:{entry_id}" in output
        assert what_is_stored(fault_stack, catalog) == before

        # What it refuses, it refuses without a trace as well.
        ledgerlake(fault_stack, "resolve", "--source-tx", "999999999", "--reason", "why", exit_code=1)
        ledgerlake(fault_stack, "resolve", "--source-tx", waiting, "--reason", " ", exit_code=1)
        with run_lock(fault_stack.source):
            ledgerlake(fault_stack, "resolve", "--source-tx", waiting, "--reason", "why", exit_code=1)
        assert what_is_stored(fault_stack, catalog) == before
    finally:
        # Leave the stack as the other tests expect it: nothing waiting, the last run published.
        ledgerlake(fault_stack, "resolve", "--source-tx", waiting, "--reason", "test", "--yes")
        after = what_is_stored(fault_stack, catalog)
        ledgerlake(fault_stack, "run")

    # `--yes` appended to `ops.resolutions`, and changed nothing else (ADR-0014).
    assert {name for name in before if before[name] != after[name]} == {NAMES.resolutions}
    assert before.keys() == after.keys()
