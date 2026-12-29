"""The queries of the incident report, as text. That they return the offending rows is tested in
tests/integration/test_incident_queries.py, against real tables."""

from __future__ import annotations

from typing import Any

import pytest

from lake.audit.gate import CHECKS_DIR
from lake.audit.reproduce import check_inputs, check_query, schema_query, with_inputs
from lake.audit.source_schema import CHECK as SCHEMA_CHECK
from lake.tables import LakeNames

NAMES = LakeNames("_x")
DUCKDB_CHECKS = sorted(path.stem for path in CHECKS_DIR.glob("*.sql") if path.stem != SCHEMA_CHECK)


def inputs(**changed: Any) -> dict[str, str]:
    given: dict[str, Any] = {
        "targets": dict(zip(NAMES.silver, (11, 12, 13), strict=True)),
        "empty_tables": (),
        "cursor": 77,
        "checkpoint_id": "c-id",
        "checkpoint_lsn": 99,
        "not_applied": (),
        "run_id": "run1",
    }
    return check_inputs(NAMES, **(given | changed))


@pytest.mark.parametrize("check", [*DUCKDB_CHECKS, SCHEMA_CHECK])
def test_a_query_fits_between_double_quotes_in_powershell_and_in_bash(check: str) -> None:
    query = schema_query() if check == SCHEMA_CHECK else check_query(check, inputs(empty_tables=NAMES.silver))
    assert not set(query) & set('"$`\\')
    assert "--" not in query  # a comment would hide what follows, if the lines were joined
    assert "%(" not in query  # a parameter that nobody would fill in
    assert query.isascii()
    # Windows allows 32,767 characters for a whole command line.
    assert len(query) < 10_000


def test_a_query_reads_the_snapshots_of_the_run_and_only_what_the_check_needs() -> None:
    query = check_query("I8", inputs())
    assert "accounts AS (SELECT * FROM silver_x.accounts AT (VERSION => 11))" in query
    assert "journal_lines AS (SELECT * FROM silver_x.journal_lines AT (VERSION => 13))" in query
    assert "bronze_x" not in query
    assert "quarantine_x" not in query


def test_an_input_brings_the_inputs_that_it_reads_itself() -> None:
    query = with_inputs("SELECT * FROM degraded_accounts", inputs())
    positions = [
        query.index(f"{name} AS (")
        for name in (
            "journal_entries",
            "quarantined_events",
            "captured_checkpoint",
            "checkpoint_balances",
            "quarantined_lines",
            "degraded_accounts",
        )
    ]
    # DuckDB reads them from first to last.
    assert positions == sorted(positions)
    assert "\nevents AS (" not in query
    # This run, and the runs that had completed when it started.
    assert "run_id = 'run1' OR run_id IN (" in query
    assert "FROM ops_x.audit_runs WHERE state = 'complete' AND cursor_lsn <= 77" in query


def test_the_changes_are_those_between_the_cursor_and_the_checkpoint_less_the_quarantined() -> None:
    query = with_inputs("SELECT * FROM events", inputs(not_applied=(5, 6)))
    assert "lsn > 77 AND lsn <= 99" in query
    assert "NOT IN (5, 6)" in query


def test_a_table_without_rows_is_not_read() -> None:
    # DuckDB cannot read the empty snapshot that `init` makes.
    query = check_query("I8", inputs(empty_tables=[NAMES.silver_lines]))
    assert "silver_x.accounts" in query
    assert "silver_x.journal_lines" not in query
