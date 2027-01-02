"""Two source transactions with the same id. Postgres uses its transaction ids again after 2^32
transactions, which no test can make it do. So the bronze here is written by the test: the recorded
stream, in which a later source transaction is given the id of an earlier one."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any, NamedTuple

import psycopg
import pytest
from pyiceberg.catalog import Catalog

from lake.applier import run as run_module
from lake.applier.assembly import ReusedTransactionId, SourceTransaction
from lake.applier.checkpoint import Checkpoint
from lake.applier.resolve import resolve
from lake.applier.run import Outcome, RunResult, run
from lake.applier.run_records import records
from lake.audit.gate import CheckResult, check_changes
from lake.audit.incident import transaction_query
from lake.audit.reproduce import check_inputs, with_inputs
from lake.bronze.envelope import MARKER_TABLE
from lake.catalog import connect_catalog
from lake.query import connect_lake
from lake.settings import StackSettings
from lake.tables import LakeNames
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, main_snapshots, new_lake, published
from tests.integration.recorded_source import RecordedSource, new_recorded_source
from tests.integration.test_quarantine import end_lsn, entry_of, posted_transactions, unbalance
from tests.support import SourceDatabases

Row = dict[str, Any]
Rows = list[Row]


class Reused(NamedTuple):
    """The recording cut in two. `older` ends in the first part and `newer` in the second."""

    first: Rows
    second: Rows
    older: int
    newer: int  # its id in the recording. In `second` it has the id of `older`
    newer_end: int

    def changes_of_newer(self) -> set[tuple[str, int]]:
        return changes(row for row in self.second if row["source_tx_id"] == self.older)


def changes(rows: Any) -> set[tuple[str, int]]:
    return {(row["source_table"], row["lsn"]) for row in rows if row["source_table"] != MARKER_TABLE}


def reuse(rows: Rows) -> Reused:
    posted = posted_transactions(rows)
    older, newer = posted[1], posted[-2]
    ends = sorted((row["lsn"], row["source_tx_id"]) for row in rows if row["op"] == "END")
    position = [tx for _, tx in ends]
    early = set(position[: position.index(older) + 3])
    assert newer not in early
    first = [row for row in rows if row["source_tx_id"] in early]
    second = [
        row | {"source_tx_id": older} if row["source_tx_id"] == newer else row
        for row in rows
        if row["source_tx_id"] not in early
    ]
    return Reused(first, second, older, newer, end_lsn(rows, newer))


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
    recorded = new_recorded_source(catalog, names, databases)
    monkeypatch.setattr(run_module, "take_checkpoint", recorded.take_checkpoint)
    return recorded


@pytest.fixture
def ask(lake_stack: StackSettings) -> Callable[[str], Rows]:
    def ask(sql: str) -> Rows:
        with connect_lake(lake_stack.lake) as conn:
            result = conn.execute(sql)
            columns = [column[0] for column in result.description or []]
            return [dict(zip(columns, row, strict=True)) for row in result.fetchall()]

    return ask


def run_once(recorded: RecordedSource) -> RunResult:
    return run(recorded.catalog, recorded.names, recorded.settings, checkpoint_timeout_seconds=1)


def everything_in_the_lake(catalog: Catalog, names: LakeNames) -> dict[str, Any]:
    """Every table with its snapshots and branches. Bronze is left out: the test delivers to it."""
    tables = (*names.silver, names.audit_runs, names.resolutions, names.rejected_events)
    found = {name: catalog.load_table(name).metadata for name in tables}
    # Sorted: the catalog does not list the snapshots in a fixed order.
    return {name: (sorted(s.snapshot_id for s in m.snapshots), m.refs) for name, m in found.items()}


def publish_the_first_part(recorded: RecordedSource, rows: Rows) -> Reused:
    """The source has all of `rows`' first part, a run has published it, and the rest has arrived."""
    reused = reuse(rows)
    recorded.commit(reused.first)
    fill_bronze(recorded.catalog, recorded.names, reused.first)
    assert run_once(recorded).outcome is Outcome.PUBLISHED
    recorded.commit(rows)
    fill_bronze(recorded.catalog, recorded.names, reused.second)
    # And the older transaction a second time, as after a restart of Debezium.
    again = [row | {"offset": row["offset"] + 10_000} for row in reused.first]
    fill_bronze(
        recorded.catalog, recorded.names, [row for row in again if row["source_tx_id"] == reused.older]
    )
    return reused


def test_a_run_applies_the_newer_transaction_whole_and_nothing_of_the_older_one(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = bronze_rows()
    reused = publish_the_first_part(recorded, rows)
    applied: list[SourceTransaction] = []

    def look(transactions: list[SourceTransaction]) -> CheckResult:
        applied.extend(transactions)
        return check_changes(transactions)

    monkeypatch.setattr(run_module, "check_changes", look)

    result = run_once(recorded)

    assert result.outcome is Outcome.PUBLISHED, result.reason
    [newer] = [tx for tx in applied if tx.source_tx_id == reused.older]
    assert newer.end_lsn == reused.newer_end
    assert {(event.source_table, event.lsn) for event in newer.events} == reused.changes_of_newer()
    # And so silver has every row of both, once.
    for source_table, silver in (
        ("journal_entries", names.silver_entries),
        ("journal_lines", names.silver_lines),
    ):
        expected = sorted(
            json.loads(row["after"])["id"] for row in rows if row["source_table"] == source_table
        )
        assert [row["id"] for row in published(catalog, silver)] == expected


def test_resolve_and_the_report_show_the_newer_transaction_only(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, ask: Callable[[str], Rows]
) -> None:
    rows = bronze_rows()
    unbalance(rows, posted_transactions(rows)[-2])
    reused = publish_the_first_part(recorded, rows)
    before = main_snapshots(catalog, names)

    result = run_once(recorded)

    assert (result.outcome, result.reason) == (Outcome.BLOCKED, "failed checks: I1, I6")
    assert main_snapshots(catalog, names) == before
    assert result.report is not None
    report = json.loads(result.report.with_suffix(".json").read_text(encoding="utf-8"))
    [suspect] = report["source_transactions_to_look_at"]
    assert suspect["source_tx_id"] == reused.older
    expected = [
        (row["source_table"], str(json.loads(row["after"])["id"]))
        for row in sorted(reused.second, key=lambda row: row["lsn"])
        if row["source_tx_id"] == reused.older and row["source_table"] != MARKER_TABLE
    ]
    shown = ask(suspect["show"].split('"')[1])
    assert sorted((row["source_table"], row["id"]) for row in shown) == sorted(expected)
    # The changes that the queries of the checks read.
    inputs = check_inputs(
        names,
        targets={},
        empty_tables=(),
        cursor=report["started_after_lsn"],
        checkpoint_id=report["checkpoint_id"],
        checkpoint_lsn=report["read_up_to_lsn"],
        not_applied=(),
        run_id=result.run_id,
    )
    read = ask(with_inputs("SELECT * FROM events", inputs))
    assert changes(row for row in read if row["source_tx_id"] == reused.older) == reused.changes_of_newer()
    assert changes(read) >= changes(reused.second)
    assert not changes(read) & changes(reused.first)

    looked = resolve(catalog, names, recorded.settings, reused.older, "test", write=False)
    assert looked.end_lsn == reused.newer_end
    assert sum(looked.changes.values()) == len(expected)
    assert looked.business_keys == [
        json.loads(row["after"])["business_key"]
        for row in reused.second
        if (row["source_tx_id"], row["source_table"]) == (reused.older, "journal_entries")
    ]
    assert [row["id"] for row in ask(transaction_query(names, reused.older, looked.end_lsn))] == [
        row["id"] for row in shown
    ]

    # Cleared, the newer one goes to quarantine and the older one stays published.
    resolve(catalog, names, recorded.settings, reused.older, "test")
    result = run_once(recorded)
    assert result.outcome is Outcome.PUBLISHED, result.reason
    entries = {row["id"] for row in published(catalog, names.silver_entries)}
    assert entry_of(rows, reused.older) in entries
    assert entry_of(rows, reused.newer) not in entries


def test_with_both_above_the_cursor_the_run_stops_and_writes_nothing(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    rows = bronze_rows()
    reused = reuse(rows)
    recorded.commit(rows)
    fill_bronze(catalog, names, reused.first + reused.second)
    before = everything_in_the_lake(catalog, names)

    for attempt in (
        lambda: run_once(recorded),
        lambda: resolve(catalog, names, recorded.settings, reused.older, "test"),
        lambda: resolve(catalog, names, recorded.settings, reused.older, "test", write=False),
    ):
        with pytest.raises(ReusedTransactionId, match=f"have the id {reused.older};"):
            attempt()

    assert everything_in_the_lake(catalog, names) == before
    assert records(catalog, names) == []


def test_after_an_earlier_run_the_run_stops_and_only_the_old_branches_are_gone(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    """Every run first drops the branches that earlier ones left, and a run that publishes leaves some.
    Apart from that, a run that stops changes nothing."""
    rows = bronze_rows()
    reused = reuse(rows)
    recorded.commit(reused.first)
    fill_bronze(catalog, names, reused.first)
    assert run_once(recorded).outcome is Outcome.PUBLISHED
    # Two of the transactions after that run have one id.
    another = posted_transactions(rows)[-3]
    waiting = [
        row | {"source_tx_id": reused.older} if row["source_tx_id"] == another else row
        for row in reused.second
    ]
    assert waiting != reused.second
    recorded.commit(rows)
    fill_bronze(catalog, names, waiting)
    before = everything_in_the_lake(catalog, names)
    record = records(catalog, names)[-1]
    branch = f"audit_{record['run_id']}"
    assert all(branch in before[table][1] for table in names.silver)

    for _ in range(2):
        with pytest.raises(ReusedTransactionId, match=f"have the id {reused.older};"):
            run_once(recorded)

        after = everything_in_the_lake(catalog, names)
        for table, (snapshots, refs) in before.items():
            kept = {name: ref for name, ref in refs.items() if name != branch}
            assert after[table] == (snapshots, kept), table
    assert records(catalog, names)[-1] == record


def test_a_run_does_not_take_another_transaction_for_its_checkpoint(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The reused id can be the checkpoint's own. The run would then stop too early, compare silver with
    numbers of a later moment, and blame the data."""
    rows = bronze_rows()
    recorded.commit(rows)
    last = max((row for row in rows if row["op"] == "END"), key=lambda row: row["lsn"])

    def take_checkpoint(conn: psycopg.Connection) -> Checkpoint:
        checkpoint = recorded.take_checkpoint_without_capture(conn)
        same_id = {"source_tx_id": checkpoint.source_tx_id}
        renamed = [row | same_id if row["source_tx_id"] == last["source_tx_id"] else row for row in rows]
        fill_bronze(catalog, names, renamed)
        recorded.deliver(conn, checkpoint)
        return checkpoint

    monkeypatch.setattr(run_module, "take_checkpoint", take_checkpoint)
    before = everything_in_the_lake(catalog, names)
    with pytest.raises(ReusedTransactionId):
        run_once(recorded)
    assert everything_in_the_lake(catalog, names) == before
