"""Milestone 3b, third pass, on the second fix of the verifier's first finding (commit a962673).

When C4 fails, the run now asks Postgres which of the changed or deleted entries still have lines,
and in which currency (`entries_with_lines` in `lake/applier/checkpoint.py`). The incident report
offers `resolve` for a changed entry only if its lines still count in the total in which silver
counts them. The builder's tests give that answer to the report by hand (`tests/unit/
test_incident.py`), and ask Postgres for deleted entries only (`tests/integration/
test_quarantine.py`). With the question limited to deleted entries, all of them still pass.

So these tests change the currency of an entry in a real Postgres, in four ways, and hold the
report to its answer in both directions, as the second-pass tests do: after a "yes" the next run
must publish, and after a "no" a `resolve` against the report must leave the run blocked.

Each of these changes takes a superuser who has switched the triggers off. All four pass at
a962673.

On a lake of the test's own, fed with the recorded change stream.
"""

from __future__ import annotations

import json
from typing import Any

import pytest
from pyiceberg.catalog import Catalog

from lake.applier import run as run_module
from lake.applier.run import Outcome
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, new_lake
from tests.integration.recorded_source import RecordedSource, new_recorded_source
from tests.support import SourceDatabases
from tests.verification.m3b_support import (
    Rows,
    deliver,
    describe,
    entry_of,
    lines_of,
    plain_entries,
    run_once,
    write_to_source,
)
from tests.verification.test_m3b_second_pass_lines_that_silver_does_not_have import (
    DELETE_ENTRY,
    DELETE_LINE,
    hold_the_report_to_its_answer,
)

SET_CURRENCY = "UPDATE journal_entries SET currency = %s WHERE id = %s"
INSERT_ENTRY = "INSERT INTO journal_entries SELECT * FROM jsonb_populate_record(NULL::journal_entries, %s)"
MOVE_LINE = "UPDATE journal_lines SET entry_id = %s, line_no = %s WHERE id = %s"


@pytest.fixture
def catalog(lake_stack: StackSettings) -> Catalog:
    return connect_catalog(lake_stack.lake)


@pytest.fixture
def names(catalog: Catalog) -> LakeNames:
    return new_lake(catalog)


@pytest.fixture
def recorded(
    catalog: Catalog, names: LakeNames, databases: SourceDatabases, monkeypatch: pytest.MonkeyPatch
) -> RecordedSource:
    """An empty Postgres, and in every run of the test a checkpoint that arrives in bronze."""
    recorded = new_recorded_source(catalog, names, databases)
    monkeypatch.setattr(run_module, "take_checkpoint", recorded.take_checkpoint)
    return recorded


@pytest.fixture
def rows(recorded: RecordedSource) -> Rows:
    """Postgres and silver both hold the whole recorded ledger, and the first run has published."""
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(recorded.catalog, recorded.names, rows)
    first = run_once(recorded)
    assert first.outcome is Outcome.PUBLISHED, describe(first)
    return rows


def a_capture_in(rows: Rows, currency: str) -> tuple[dict[str, Any], Rows]:
    """An ordinary capture in this currency that nothing else refers to: its entry and its lines."""
    for source_tx in plain_entries(rows):
        entry = entry_of(rows, source_tx)
        if (entry["entry_type"], entry["currency"]) == ("CAPTURE", currency):
            return entry, lines_of(rows, entry["id"])
    raise AssertionError(f"the recording has no capture in {currency}")


def test_the_currency_of_an_entry_is_changed_and_its_lines_stay(recorded: RecordedSource, rows: Rows) -> None:
    """SPEC.md: C4 cannot be cleared for a journal entry "whose currency was changed". Its lines
    count in another total in the source from then on, and no row image of a line says so."""
    entry, _ = a_capture_in(rows, "EUR")
    write_to_source(recorded, (SET_CURRENCY, ("USD", entry["id"])))
    source_tx = deliver(recorded, [("journal_entries", "u", entry, entry | {"currency": "USD"})])

    hold_the_report_to_its_answer(recorded, source_tx, spec_says=False)


def test_the_currency_of_an_entry_is_changed_and_all_its_lines_are_deleted(
    recorded: RecordedSource, rows: Rows
) -> None:
    """No line of the entry counts in any total of the source any more, so whichever answer the
    report gives has to be true."""
    entry, lines = a_capture_in(rows, "EUR")
    write_to_source(
        recorded, (SET_CURRENCY, ("USD", entry["id"])), *((DELETE_LINE, (line["id"],)) for line in lines)
    )
    source_tx = deliver(
        recorded,
        [
            ("journal_entries", "u", entry, entry | {"currency": "USD"}),
            *(("journal_lines", "d", line, None) for line in lines),
        ],
    )

    hold_the_report_to_its_answer(recorded, source_tx, spec_says=None)


def test_an_entry_is_replaced_by_one_with_the_same_id_in_another_currency(
    recorded: RecordedSource, rows: Rows
) -> None:
    """A delete and an insert, and no update: the currency changes all the same, and the lines stay."""
    entry, _ = a_capture_in(rows, "EUR")
    other = entry | {"currency": "USD"}
    write_to_source(recorded, (DELETE_ENTRY, (entry["id"],)), (INSERT_ENTRY, (json.dumps(other),)))
    source_tx = deliver(
        recorded, [("journal_entries", "d", entry, None), ("journal_entries", "c", None, other)]
    )

    hold_the_report_to_its_answer(recorded, source_tx, spec_says=None)


def test_the_lines_of_an_entry_move_to_an_entry_in_another_currency_and_the_entry_is_deleted(
    recorded: RecordedSource, rows: Rows
) -> None:
    """Here every line has an old and a new row image, so S1 can account for all of it."""
    entry, lines = a_capture_in(rows, "EUR")
    target, _ = a_capture_in(rows, "USD")
    moved = [line | {"entry_id": target["id"], "line_no": line["line_no"] + 10} for line in lines]
    write_to_source(
        recorded,
        *((MOVE_LINE, (line["entry_id"], line["line_no"], line["id"])) for line in moved),
        (DELETE_ENTRY, (entry["id"],)),
    )
    source_tx = deliver(
        recorded,
        [
            *(("journal_lines", "u", line, new) for line, new in zip(lines, moved, strict=True)),
            ("journal_entries", "d", entry, None),
        ],
    )

    hold_the_report_to_its_answer(recorded, source_tx, spec_says=True)
