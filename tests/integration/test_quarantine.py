"""Quarantine and `resolve`, on a lake of the test's own that is fed with the recorded stream."""

from __future__ import annotations

import json
from typing import Any

import pytest
from pyiceberg.catalog import Catalog

from lake.applier import run as run_module
from lake.applier.lock import AnotherRunIsActive, run_lock
from lake.applier.resolve import ResolveRefused, resolutions, resolve
from lake.applier.run import Outcome, RunResult, run
from lake.applier.run_records import PUBLISHING, append_record, records
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from source.connection import connect
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, main_snapshots, new_lake, published
from tests.integration.recorded_source import RecordedSource, new_recorded_source
from tests.support import SUPERUSER, SourceDatabases

Rows = list[dict[str, Any]]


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


def run_once(recorded: RecordedSource) -> RunResult:
    return run(recorded.catalog, recorded.names, recorded.settings, checkpoint_timeout_seconds=1)


def posted_transactions(rows: Rows) -> list[int]:
    """The source transactions that post an entry, in commit order. Without those that a reversal
    names or that are one, so that breaking one of them breaks no other."""
    images = {row["source_tx_id"]: json.loads(row["after"]) for row in rows if is_entry(row)}
    reversed_ids = {image["reverses_entry_id"] for image in images.values()}
    ends = sorted((row["lsn"], row["source_tx_id"]) for row in rows if row["op"] == "END")
    return [
        tx
        for _, tx in ends
        if tx in images and not images[tx]["reverses_entry_id"] and images[tx]["id"] not in reversed_ids
    ]


def is_entry(row: dict[str, Any]) -> bool:
    return bool(row["source_table"] == "journal_entries")


def change_image(rows: Rows, source_tx_id: int, table: str, **values: Any) -> None:
    """Change one row that the source transaction inserted, in the recording. The source and bronze
    are both filled from it, so this is what a fault in the source looks like."""
    row = next(row for row in rows if (row["source_tx_id"], row["source_table"]) == (source_tx_id, table))
    row["after"] = json.dumps(json.loads(row["after"]) | values)


def unbalance(rows: Rows, source_tx_id: int) -> None:
    """One more unit on the first line, and on every later balance of its account, as if the
    counters had been updated to match."""
    line = next(
        row for row in rows if (row["source_tx_id"], row["source_table"]) == (source_tx_id, "journal_lines")
    )
    image = json.loads(line["after"])
    line["after"] = json.dumps(image | {"amount_minor": image["amount_minor"] + 1})
    updates = [
        row
        for row in rows
        if row["source_table"] == "accounts" and json.loads(row["after"])["id"] == image["account_id"]
    ]
    changed = next(row["lsn"] for row in updates if row["source_tx_id"] == source_tx_id)
    for row in updates:
        for side in ("before", "after"):
            if row[side] and (row["lsn"] > changed or (row["lsn"] == changed and side == "after")):
                account = json.loads(row[side])
                account["balance_minor"] += 1 if image["side"] == account["normal_side"] else -1
                row[side] = json.dumps(account)


def end_lsn(rows: Rows, source_tx_id: int) -> int:
    return int(next(r["lsn"] for r in rows if r["op"] == "END" and r["source_tx_id"] == source_tx_id))


def entry_ids(catalog: Catalog, names: LakeNames) -> set[str]:
    return {row["id"] for row in published(catalog, names.silver_entries)}


def entry_of(rows: Rows, source_tx_id: int) -> str:
    return str(
        next(json.loads(r["after"])["id"] for r in rows if is_entry(r) and r["source_tx_id"] == source_tx_id)
    )


def test_a_blocked_run_does_not_count_what_it_quarantined(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    """Two faults. Each blocked run puts the malformed transaction into quarantine again. If those
    rows counted, S1 would take its lines away more than once."""
    rows = bronze_rows()
    malformed, unbalanced = posted_transactions(rows)[2:4]
    change_image(rows, malformed, "journal_entries", entry_type="CHARGEBACK")
    unbalance(rows, unbalanced)
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    before = main_snapshots(catalog, names)

    for _ in range(2):
        result = run_once(recorded)
        assert (result.outcome, result.reason) == (Outcome.BLOCKED, "failed checks: I1, I6")
        assert [(q.transaction.source_tx_id, q.rejected_by) for q in result.quarantined] == [
            (malformed, "C1")
        ]
        assert result.report is not None
        assert result.report.is_file()
        assert main_snapshots(catalog, names) == before

    resolve(catalog, names, recorded.settings, unbalanced, "test")
    result = run_once(recorded)

    assert result.outcome is Outcome.PUBLISHED, result.reason
    assert {(q.transaction.source_tx_id, q.rejected_by) for q in result.quarantined} == {
        (malformed, "C1"),
        (unbalanced, "resolve"),
    }
    everything = {json.loads(row["after"])["id"] for row in rows if is_entry(row)}
    in_quarantine = {entry_of(rows, malformed), entry_of(rows, unbalanced)}
    assert entry_ids(catalog, names) == everything - in_quarantine
    # The rows of all three runs are there; the record says whose count.
    stored = catalog.load_table(names.rejected_events).scan().to_arrow().to_pylist()
    assert len({row["run_id"] for row in stored}) == 3
    assert json.loads(records(catalog, names)[-1]["quarantined_source_txs"]) == [unbalanced, malformed]

    # A run that quarantines nothing itself still accounts for both.
    assert run_once(recorded).outcome is Outcome.PUBLISHED


def test_a_run_that_dies_after_it_wrote_to_quarantine_does_not_count(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    rows = bronze_rows()
    malformed = posted_transactions(rows)[2]
    change_image(rows, malformed, "journal_entries", entry_type="CHARGEBACK")
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)

    class Killed(Exception):
        pass

    def die(name: str) -> None:
        if name == "run.after_quarantine":
            raise Killed

    with monkeypatch.context() as patch:
        patch.setattr(run_module, "crash_point", die)
        with pytest.raises(Killed):
            run_once(recorded)
    assert len(catalog.load_table(names.rejected_events).scan().to_arrow()) > 0
    assert records(catalog, names) == []

    # Two runs: the first quarantines it again, the second reads what earlier runs have left.
    for expected in ([malformed], []):
        assert run_once(recorded).outcome is Outcome.PUBLISHED
        assert json.loads(records(catalog, names)[-1]["quarantined_source_txs"]) == expected


def test_a_reversal_of_a_quarantined_entry_is_quarantined_in_a_later_run_too(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    rows = bronze_rows()
    reversal = next(row for row in rows if is_entry(row) and json.loads(row["after"])["reverses_entry_id"])
    original_id = json.loads(reversal["after"])["reverses_entry_id"]
    original = next(row for row in rows if is_entry(row) and json.loads(row["after"])["id"] == original_id)
    change_image(rows, original["source_tx_id"], "journal_entries", entry_type="CHARGEBACK")
    # Cut the stream between the two, so that the reversal comes in the second run.
    cut = end_lsn(rows, original["source_tx_id"])
    assert cut < end_lsn(rows, reversal["source_tx_id"])
    first = [row for row in rows if row["lsn"] <= cut]
    recorded.commit(first)
    fill_bronze(catalog, names, first)
    assert run_once(recorded).outcome is Outcome.PUBLISHED

    recorded.commit(rows)
    fill_bronze(catalog, names, [row for row in rows if row["lsn"] > cut])
    result = run_once(recorded)

    assert result.outcome is Outcome.PUBLISHED, result.reason
    assert (reversal["source_tx_id"], "C3") in {
        (q.transaction.source_tx_id, q.rejected_by) for q in result.quarantined
    }


def test_an_illegal_change_blocks_before_anything_is_written(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    """The delete stands in one source transaction with a malformed row. Quarantine must not hide it."""
    rows = bronze_rows()
    recorded.commit(rows)
    tx = posted_transactions(rows)[2]
    change_image(rows, tx, "journal_entries", entry_type="CHARGEBACK")
    line = next(r for r in rows if (r["source_tx_id"], r["source_table"]) == (tx, "journal_lines"))
    line.update(op="d", before=line["after"], after=None)
    fill_bronze(catalog, names, rows)

    result = run_once(recorded)

    assert (result.outcome, result.reason) == (Outcome.BLOCKED, "failed checks: C4")
    assert set(catalog.load_table(names.silver_lines).metadata.refs) == {"main"}
    assert catalog.load_table(names.rejected_events).current_snapshot() is None
    assert result.report is not None
    report = json.loads(result.report.with_suffix(".json").read_text(encoding="utf-8"))
    assert [check["source_transactions"] for check in report["failed_checks"]] == [[tx]]


@pytest.mark.parametrize("left", [0, 1], ids=["all its lines", "all but one line"])
def test_the_report_knows_whether_a_deleted_entry_still_has_lines_in_the_source(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, left: int
) -> None:
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    assert run_once(recorded).outcome is Outcome.PUBLISHED
    # Delete one published entry, in Postgres and in what change capture delivers.
    tx = posted_transactions(rows)[0]
    [entry] = [row for row in rows if is_entry(row) and row["source_tx_id"] == tx]
    lines = [row for row in rows if (row["source_tx_id"], row["source_table"]) == (tx, "journal_lines")]
    deleted = [entry, *lines[left:]]
    with connect(recorded.settings, SUPERUSER) as conn:
        conn.execute("SET LOCAL session_replication_role = replica")
        for row in deleted:
            table, row_id = row["source_table"], json.loads(row["after"])["id"]
            conn.execute(f"DELETE FROM {table} WHERE id = %s".encode(), (row_id,))
    deletes = [
        {**row, "op": "d", "before": row["after"], "after": None, "source_tx_id": 5000, "offset": 9000 + n}
        for n, row in enumerate(deleted)
    ]
    end = next(row for row in rows if row["op"] == "END")
    last = max(row["lsn"] for row in catalog.load_table(names.bronze_events).scan().to_arrow().to_pylist())
    for lsn, row in enumerate(deletes, start=last + 1):
        row["lsn"] = lsn
    marker = json.dumps(json.loads(end["after"]) | {"event_count": len(deletes)})
    fill_bronze(
        catalog,
        names,
        [*deletes, {**end, "source_tx_id": 5000, "lsn": last + 100, "offset": 9999, "after": marker}],
    )

    result = run_once(recorded)

    assert (result.outcome, result.reason) == (Outcome.BLOCKED, "failed checks: C4")
    assert result.report is not None
    [c4] = json.loads(result.report.with_suffix(".json").read_text(encoding="utf-8"))["failed_checks"]
    assert c4["resolvable"] is (left == 0)
    # And the answer is true, whichever it is.
    resolve(catalog, names, recorded.settings, 5000, "test")
    after = run_once(recorded)
    assert (after.outcome is Outcome.PUBLISHED) is (left == 0), after.reason


def test_resolve_refuses_an_id_that_is_not_waiting(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    applied, waiting = posted_transactions(rows)[0], 999_999_999
    assert run_once(recorded).outcome is Outcome.PUBLISHED
    # One that is in silver already, and one that nobody has seen.
    for source_tx in (applied, waiting):
        with pytest.raises(ResolveRefused, match="not waiting to be applied"):
            resolve(catalog, names, recorded.settings, source_tx, "typing error")
    assert resolutions(catalog, names) == {}


def test_resolve_refuses_while_the_cursor_can_move(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    source_tx = posted_transactions(rows)[0]
    with run_lock(recorded.settings), pytest.raises(AnotherRunIsActive):
        resolve(catalog, names, recorded.settings, source_tx, "a run is active")
    append_record(
        catalog, names, run_id="dead", state=PUBLISHING, cursor=1, targets=main_snapshots(catalog, names)
    )
    with pytest.raises(ResolveRefused, match="a run died while it published"):
        resolve(catalog, names, recorded.settings, source_tx, "a publish is open")
    assert resolutions(catalog, names) == {}


def test_a_transaction_is_resolved_once_and_with_a_reason(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    source_tx = posted_transactions(rows)[0]
    with pytest.raises(ResolveRefused, match="a reason is needed"):
        resolve(catalog, names, recorded.settings, source_tx, "  ")

    resolution = resolve(catalog, names, recorded.settings, source_tx, "first")

    # It says what the id stands for, so that a mistyped one is noticed.
    assert resolution.changes["journal_entries c"] == 1
    assert len(resolution.business_keys) == 1
    with pytest.raises(ResolveRefused, match="resolved already"):
        resolve(catalog, names, recorded.settings, source_tx, "second")
    assert resolutions(catalog, names) == {(source_tx, end_lsn(rows, source_tx)): "first"}


def test_looking_at_a_transaction_writes_nothing_and_refuses_what_resolve_refuses(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    source_tx = posted_transactions(rows)[0]

    looked = resolve(catalog, names, recorded.settings, source_tx, "why", write=False)

    assert catalog.load_table(names.resolutions).current_snapshot() is None
    assert looked.changes["journal_entries c"] == 1
    # So a person who may look may also write: nothing new is refused with --yes.
    for bad_tx, reason in ((999_999_999, "why"), (source_tx, " ")):
        with pytest.raises(ResolveRefused):
            resolve(catalog, names, recorded.settings, bad_tx, reason, write=False)
    with run_lock(recorded.settings), pytest.raises(AnotherRunIsActive):
        resolve(catalog, names, recorded.settings, source_tx, "why", write=False)
    assert resolve(catalog, names, recorded.settings, source_tx, "why") == looked
    with pytest.raises(ResolveRefused, match="resolved already"):
        resolve(catalog, names, recorded.settings, source_tx, "why", write=False)
