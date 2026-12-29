"""The queries of an incident report return the rows that the gate found. The gate reads through
PyIceberg and memory, the queries through DuckDB and the catalog, so each of them can be wrong alone."""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Callable
from dataclasses import replace
from pathlib import Path
from typing import Any, NamedTuple

import psycopg
import pytest
from pyiceberg.catalog import Catalog

from lake.applier import run as run_module
from lake.applier.assembly import assemble
from lake.applier.checkpoint import Checkpoint
from lake.applier.run import Outcome, RunResult, run
from lake.audit.gate import CHECKS, event_table
from lake.audit.incident import Incident, write_report
from lake.audit.reproduce import (
    check_inputs,
    schema_query,
    source_command,
    tables_without_rows,
    with_inputs,
)
from lake.catalog import connect_catalog
from lake.query import connect_lake
from lake.settings import REPO_ROOT, StackSettings
from lake.tables import SILVER_LINES, arrow_table
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, new_lake
from tests.integration.recorded_source import RecordedSource, new_recorded_source
from tests.support import SourceDatabases

Row = dict[str, Any]
Rows = list[Row]


class Blocked(NamedTuple):
    incident: Incident
    markdown: str
    report: dict[str, Any]  # the JSON file

    def failed(self, check: str) -> dict[str, Any]:
        by_check: dict[str, dict[str, Any]] = {
            found["check"]: found for found in self.report["failed_checks"]
        }
        return by_check[check]

    def offending(self) -> dict[str, Rows]:
        """What the gate found, by check."""
        return {check.check: check.offending for check in self.incident.checks if not check.passed}


def run_with(source: RecordedSource, write: Callable[[Incident], Path]) -> RunResult:
    """One run, whose checkpoint the test delivers and whose report goes through `write`."""

    def take_checkpoint(conn: psycopg.Connection) -> Checkpoint:
        checkpoint = source.take_checkpoint(conn)
        table = source.catalog.load_table(source.names.bronze_events)
        delivered = table.scan(f"source_tx_id = {checkpoint.source_tx_id}").to_arrow().to_pylist()
        fill_bronze(source.catalog, source.names, sent_again(delivered))
        return checkpoint

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(run_module, "take_checkpoint", take_checkpoint)
        patch.setattr(run_module, "write_report", write)
        return run(source.catalog, source.names, source.settings, checkpoint_timeout_seconds=1)


def run_that_is_blocked(source: RecordedSource, folder: Path) -> Blocked:
    seen: list[Incident] = []

    def write_and_remember(incident: Incident) -> Path:
        empty = tables_without_rows(source.catalog, incident.targets)
        seen.append(replace(incident, empty_tables=empty))
        return write_report(seen[-1], folder)

    result = run_with(source, write_and_remember)
    assert result.outcome is Outcome.BLOCKED
    assert result.report is not None, result.reason
    report = json.loads(result.report.with_suffix(".json").read_text(encoding="utf-8"))
    return Blocked(seen[0], result.report.read_text(encoding="utf-8"), report)


def image(row: Row) -> Row:
    after: Row = json.loads(row["after"])
    return after


def change_image(row: Row, **columns: Any) -> None:
    row["after"] = json.dumps(image(row) | columns)


def entries_of_type(rows: Rows, entry_type: str) -> Rows:
    entries = [row for row in rows if row["source_table"] == "journal_entries"]
    return [row for row in entries if image(row)["entry_type"] == entry_type]


def lines_of(rows: Rows, entry: Row) -> Rows:
    lines = [row for row in rows if row["source_table"] == "journal_lines"]
    return [row for row in lines if image(row)["entry_id"] == image(entry)["id"]]


def pay_out_too_much(rows: Rows) -> None:
    """I1, I5, I6, I7, S1 and S2: one line of the payout is changed, and nothing else."""
    [payout] = entries_of_type(rows, "PAYOUT")
    [debit] = [line for line in lines_of(rows, payout) if image(line)["side"] == "DEBIT"]
    change_image(debit, amount_minor=10**9)


def break_every_invariant(rows: Rows) -> None:
    pay_out_too_much(rows)
    # I2: one of the two lines of a settlement moves to an earlier entry. Not to a later one: C3
    # would put the transaction into quarantine.
    first, second = entries_of_type(rows, "SETTLEMENT")[:2]
    change_image(lines_of(rows, second)[0], entry_id=image(first)["id"])
    # I3: two captures have the same business key.
    first, second = entries_of_type(rows, "CAPTURE")[:2]
    change_image(second, business_key=image(first)["business_key"])
    # I4: two reversals reverse the same entry.
    first, second = entries_of_type(rows, "REVERSAL")[:2]
    change_image(second, reverses_entry_id=image(first)["reverses_entry_id"])


def sent_again(rows: Rows) -> Rows:
    """Debezium can send an event a second time. The run drops the copy, and so must the queries."""
    return [{**row, "offset": row["offset"] + 10_000} for row in rows]


@pytest.fixture(scope="module")
def catalog(lake_stack: StackSettings) -> Catalog:
    return connect_catalog(lake_stack.lake)


def new_source(catalog: Catalog, databases: SourceDatabases) -> RecordedSource:
    """Postgres with the schema and no rows, and an empty lake."""
    return new_recorded_source(catalog, new_lake(catalog), databases)


@pytest.fixture(scope="module")
def blocked(
    catalog: Catalog, databases: SourceDatabases, tmp_path_factory: pytest.TempPathFactory
) -> Blocked:
    """A run in which every check of the gate fails, all at once."""
    source = new_source(catalog, databases)
    source.commit(bronze_rows())
    rows = bronze_rows()
    break_every_invariant(rows)
    fill_bronze(catalog, source.names, rows + sent_again(rows))
    # I8: silver has two of the lines already, as after a publish that nobody finished.
    lines = [image(row) for row in rows if row["source_table"] == "journal_lines"][:2]
    catalog.load_table(source.names.silver_lines).append(arrow_table(SILVER_LINES, lines))
    return run_that_is_blocked(source, tmp_path_factory.mktemp("incident"))


@pytest.fixture(scope="module")
def blocked_later(
    catalog: Catalog, databases: SourceDatabases, tmp_path_factory: pytest.TempPathFactory
) -> Blocked:
    """A second run, after one that completed. Each of the two puts a source transaction into
    quarantine."""
    source = new_source(catalog, databases)
    rows = bronze_rows()
    pay_out_too_much(rows)
    captures = entries_of_type(rows, "CAPTURE")
    for capture in (captures[0], captures[-1]):
        change_image(capture, entry_type="CHARGEBACK")
    # In commit order. The first run gets thirteen: the first capture, and not the payout.
    ends = sorted((row["lsn"], row["source_tx_id"]) for row in rows if row["op"] == "END")
    early = {source_tx_id for _, source_tx_id in ends[:13]}

    source.commit([row for row in bronze_rows() if row["source_tx_id"] in early])
    fill_bronze(catalog, source.names, [row for row in rows if row["source_tx_id"] in early])
    first = run_with(source, write_report)
    assert first.outcome is Outcome.PUBLISHED, first.reason
    assert len(first.quarantined) == 1

    source.commit(bronze_rows())
    fill_bronze(catalog, source.names, [row for row in rows if row["source_tx_id"] not in early])
    return run_that_is_blocked(source, tmp_path_factory.mktemp("incident"))


@pytest.fixture
def ask(lake_stack: StackSettings) -> Callable[[str], Rows]:
    """Run a query as `lake.query` does, and return the rows as the gate does."""

    def ask(sql: str) -> Rows:
        with connect_lake(lake_stack.lake) as conn:
            result = conn.execute(sql)
            columns = [column[0] for column in result.description or []]
            return [dict(zip(columns, row, strict=True)) for row in result.fetchall()]

    return ask


@pytest.mark.parametrize("check", CHECKS)
def test_the_query_in_the_report_returns_the_offending_rows(
    blocked: Blocked, ask: Callable[[str], Rows], check: str
) -> None:
    offending = blocked.offending()
    assert check in offending, f"{check} passes on this lake: `break_every_invariant` has to break it"
    assert ask(blocked.failed(check)["query"]) == offending[check]


def test_the_queries_account_for_the_quarantine_of_this_run_and_of_earlier_ones(
    blocked_later: Blocked, ask: Callable[[str], Rows]
) -> None:
    assert blocked_later.incident.cursor > 0
    [rejected] = blocked_later.incident.quarantined
    offending = blocked_later.offending()
    assert {"I1", "I6", "I7", "S1", "S2"} <= offending.keys()
    # The lines of both captures, and only three of them are of this run's.
    [lines] = [row for row in offending["S1"] if row["total"].endswith("debits")]
    assert lines["quarantined"] > 0
    assert rejected.rejected_by == "C1"
    for check, rows in offending.items():
        assert ask(blocked_later.failed(check)["query"]) == rows, check


def test_the_query_for_c4_returns_the_illegal_changes(
    catalog: Catalog, databases: SourceDatabases, tmp_path: Path, ask: Callable[[str], Rows]
) -> None:
    source = new_source(catalog, databases)
    source.commit(bronze_rows())
    rows = bronze_rows()
    for line in [row for row in rows if row["source_table"] == "journal_lines"][:2]:
        line.update(op="d", before=line["after"], after=None)
    fill_bronze(catalog, source.names, rows + sent_again(rows))

    blocked = run_that_is_blocked(source, tmp_path)

    assert list(blocked.offending()) == ["C4"]
    assert len(blocked.offending()["C4"]) == 2
    assert ask(blocked.failed("C4")["query"]) == blocked.offending()["C4"]


def test_a_query_works_when_a_table_never_had_a_row(
    catalog: Catalog, databases: SourceDatabases, tmp_path: Path, ask: Callable[[str], Rows]
) -> None:
    """The first run, after everything but the platform accounts was lost on the way."""
    source = new_source(catalog, databases)
    source.commit(bronze_rows())
    rows = bronze_rows()
    first = min((row for row in rows if row["op"] == "END"), key=lambda row: row["lsn"])
    fill_bronze(catalog, source.names, [row for row in rows if row["source_tx_id"] == first["source_tx_id"]])

    blocked = run_that_is_blocked(source, tmp_path)

    assert blocked.incident.empty_tables == [source.names.silver_entries, source.names.silver_lines]
    assert list(blocked.offending()) == ["S1", "S2"]
    for check, offending in blocked.offending().items():
        assert ask(blocked.failed(check)["query"]) == offending


def test_the_changes_are_the_ones_that_the_run_applied(
    catalog: Catalog, blocked: Blocked, ask: Callable[[str], Rows]
) -> None:
    """As if the run had started in the middle, had not got to the end, and had put one source
    transaction into quarantine."""
    names = blocked.incident.names
    everything = assemble(catalog.load_table(names.bronze_events).scan().to_arrow().to_pylist(), cursor=0)
    before, quarantined, *applied, _ = everything[5:20]
    inputs = check_inputs(
        names,
        targets={},
        empty_tables=(),
        cursor=before.end_lsn,
        checkpoint_id="",
        checkpoint_lsn=applied[-1].end_lsn,
        not_applied=[quarantined.source_tx_id],
        run_id="",
    )

    found = ask(with_inputs("SELECT * FROM events", inputs))

    expected = event_table(event for transaction in applied for event in transaction.events).to_pylist()
    assert in_order(found) == in_order(expected)


def in_order(events: Rows) -> Rows:
    """With parsed row images: bronze and the gate do not put the same blanks into the JSON text."""
    parsed = [
        event | {side: event[side] and json.loads(event[side]) for side in ("before", "after")}
        for event in events
    ]
    return sorted(parsed, key=lambda event: (event["lsn"], event["source_table"], event["key"]))


def paste(command: str, settings: StackSettings, folder: Path) -> str:
    """Run a command as a person would, in the shell of the machine: its quoting is a part of the test."""
    on_windows = os.name == "nt"
    script = folder / ("command.ps1" if on_windows else "command.sh")
    script.write_text(command, encoding="utf-8")
    shell = ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File"] if on_windows else ["bash"]
    result = subprocess.run(
        [*shell, str(script)],
        cwd=REPO_ROOT,
        env={**os.environ, **settings.env},
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


def test_a_command_can_be_pasted_from_the_text_into_a_shell(
    lake_stack: StackSettings, blocked: Blocked, tmp_path: Path
) -> None:
    command = blocked.failed("I1")["command"]
    assert f"```text\n{command}\n```" in blocked.markdown
    output = paste(command, lake_stack, tmp_path)
    for row in blocked.offending()["I1"]:
        assert row["entry_id"] in output


def test_the_command_for_c5_asks_the_source_database_of_the_stack(
    lake_stack: StackSettings, tmp_path: Path
) -> None:
    # The source schema of the stack is sound, so there is nothing to find.
    output = paste(source_command(schema_query()), lake_stack, tmp_path)
    assert "expected" in output
    assert "(0 rows)" in output
