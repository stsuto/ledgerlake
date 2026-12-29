"""One run on a lake of its own, fed with the recorded change stream. No Kafka and no Debezium:
these tests are about what a run does to silver. The checkpoint is written to a real Postgres that
holds the recorded ledger, and the test delivers it to bronze (`recorded_source.py`)."""

from __future__ import annotations

import json
from typing import Any

import psycopg
import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.table import Table

from lake.applier import publish as publish_module
from lake.applier import run as run_module
from lake.applier.checkpoint import Checkpoint, CheckpointNotCaptured, LedgerBusy
from lake.applier.lock import AnotherRunIsActive
from lake.applier.publish import PublishRejected, move_main
from lake.applier.run import Outcome, RunResult, run
from lake.applier.run_records import records
from lake.audit.gate import audit
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import SILVER_LINES, LakeNames, arrow_table
from source.connection import APP, OWNER, RUN, SourceSettings, connect
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, main_snapshots, new_lake, published
from tests.integration.pipeline import ALL_PASSED
from tests.integration.recorded_source import COMMITTED_AT, RecordedSource, new_recorded_source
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
    """An empty Postgres, and in every run of the test a checkpoint that arrives in bronze."""
    recorded = new_recorded_source(catalog, names, databases)
    monkeypatch.setattr(run_module, "take_checkpoint", recorded.take_checkpoint)
    return recorded


def run_once(recorded: RecordedSource) -> RunResult:
    # Everything a run waits for here is in bronze before it waits, so a second is plenty.
    return run(recorded.catalog, recorded.names, recorded.settings, checkpoint_timeout_seconds=1)


def end_markers(rows: Rows) -> Rows:
    return sorted((row for row in rows if row["op"] == "END"), key=lambda row: row["lsn"])


def bronze(catalog: Catalog, names: LakeNames) -> Rows:
    rows: Rows = catalog.load_table(names.bronze_events).scan().to_arrow().to_pylist()
    return rows


def checkpoint_ids(recorded: RecordedSource) -> list[str]:
    """The checkpoints in Postgres, oldest first."""
    with connect(recorded.settings, RUN) as conn:
        rows = conn.execute("SELECT id::text FROM source_checkpoints ORDER BY created_at").fetchall()
    return [row[0] for row in rows]


def last_images(rows: Rows, table: str) -> dict[Any, dict[str, Any]]:
    """The newest `after` image of every row of a source table, straight from the recording."""
    changes = sorted((row for row in rows if row["source_table"] == table), key=lambda row: row["lsn"])
    images = [json.loads(row["after"]) for row in changes]
    return {image["id"]: image for image in images}


def assert_silver_equals_the_recording(catalog: Catalog, names: LakeNames, rows: Rows) -> None:
    for source_table, silver_table in (
        ("accounts", names.silver_accounts),
        ("journal_entries", names.silver_entries),
        ("journal_lines", names.silver_lines),
    ):
        silver = published(catalog, silver_table)
        for row in silver:
            if "created_at" in row:
                row["created_at"] = row["created_at"].strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        expected = last_images(rows, source_table)
        assert silver == [expected[key] for key in sorted(expected)]


def test_a_run_publishes_every_complete_transaction(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)

    result = run_once(recorded)

    # The 37 of the recording, and the run's own checkpoint.
    assert (result.outcome, result.transactions) == (Outcome.PUBLISHED, 38)
    assert_silver_equals_the_recording(catalog, names, rows)
    # The run record names the cursor and exactly the three snapshots that are published.
    publishing, record = records(catalog, names)
    assert (publishing["seq"], publishing["state"], publishing["run_id"]) == (1, "publishing", result.run_id)
    assert (record["seq"], record["state"], record["run_id"]) == (2, "complete", result.run_id)
    [*_, checkpoint_marker] = end_markers(bronze(catalog, names))
    assert checkpoint_marker["lsn"] > end_markers(rows)[-1]["lsn"]
    assert record["cursor_lsn"] == checkpoint_marker["lsn"]
    assert record["checkpoint_id"] == checkpoint_ids(recorded)[0]
    assert record["checkpoint_committed_at"] == COMMITTED_AT
    assert main_snapshots(catalog, names) == {
        names.silver_accounts: record["accounts_snapshot_id"],
        names.silver_entries: record["entries_snapshot_id"],
        names.silver_lines: record["lines_snapshot_id"],
    }
    assert json.loads(record["check_results"]) == ALL_PASSED
    assert json.loads(record["quarantined_source_txs"]) == json.loads(record["degraded_accounts"]) == []


def test_an_idle_second_run_publishes_its_checkpoint_and_no_new_snapshot(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    recorded.commit(bronze_rows())
    fill_bronze(catalog, names, bronze_rows())
    run_once(recorded)
    before = main_snapshots(catalog, names)

    result = run_once(recorded)

    assert (result.outcome, result.transactions) == (Outcome.PUBLISHED, 1)
    assert main_snapshots(catalog, names) == before
    _, first, _, second = records(catalog, names)
    assert (second["state"], second["seq"]) == ("complete", 4)
    # The cursor moves past the checkpoint, so the next run does not see it again.
    assert second["cursor_lsn"] == end_markers(bronze(catalog, names))[-1]["lsn"] > first["cursor_lsn"]
    assert {first["checkpoint_id"], second["checkpoint_id"]} == set(checkpoint_ids(recorded))


def test_a_run_on_an_empty_ledger_publishes_only_its_checkpoint(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    before = main_snapshots(catalog, names)
    result = run_once(recorded)
    assert (result.outcome, result.transactions) == (Outcome.PUBLISHED, 1)
    assert main_snapshots(catalog, names) == before


def test_a_run_stops_at_its_checkpoint(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Traffic goes on while a run waits. What commits after the checkpoint is not in its numbers,
    so it must be left for the next run even if bronze has it already."""
    rows = bronze_rows()
    middle = end_markers(rows)[18]["lsn"]
    recorded.commit([row for row in rows if row["lsn"] <= middle])
    fill_bronze(catalog, names, [row for row in rows if row["lsn"] <= middle])

    def more_arrives_after_the_checkpoint(conn: psycopg.Connection) -> Checkpoint:
        checkpoint = recorded.take_checkpoint(conn)
        fill_bronze(catalog, names, [row for row in rows if row["lsn"] > middle])
        return checkpoint

    monkeypatch.setattr(run_module, "take_checkpoint", more_arrives_after_the_checkpoint)

    result = run_once(recorded)

    assert (result.outcome, result.transactions) == (Outcome.PUBLISHED, 20)
    _, record = records(catalog, names)
    assert middle < record["cursor_lsn"] < end_markers(rows)[19]["lsn"]


def test_a_checkpoint_that_never_arrives_ends_the_run_without_a_trace(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorded.commit(bronze_rows())
    fill_bronze(catalog, names, bronze_rows())
    monkeypatch.setattr(run_module, "take_checkpoint", recorded.take_checkpoint_without_capture)
    before = main_snapshots(catalog, names)

    with pytest.raises(CheckpointNotCaptured, match=r"not in bronze after 1 s.*Debezium"):
        run_once(recorded)

    assert len(checkpoint_ids(recorded)) == 1
    assert records(catalog, names) == []
    assert main_snapshots(catalog, names) == before


def test_a_run_waits_for_every_transaction_before_its_checkpoint(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    """One event has not arrived, and the checkpoint, which was written later, has. Applying the
    checkpoint would move the cursor past the transaction that is not complete."""
    rows = bronze_rows()
    late = next(row for row in rows if row["source_table"] == "journal_lines")
    recorded.commit(rows)
    fill_bronze(catalog, names, [row for row in rows if row is not late])
    before = main_snapshots(catalog, names)

    with pytest.raises(CheckpointNotCaptured, match=f"source transaction {late['source_tx_id']} "):
        run_once(recorded)
    assert records(catalog, names) == []
    assert main_snapshots(catalog, names) == before

    # When it arrives, the next run applies everything, the first run's checkpoint included.
    fill_bronze(catalog, names, [late])
    assert run_once(recorded).transactions == 39
    assert_silver_equals_the_recording(catalog, names, rows)


def test_a_source_schema_that_breaks_the_contract_blocks_the_run_before_it_reads_bronze(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorded.commit(bronze_rows())
    fill_bronze(catalog, names, bronze_rows())
    with connect(recorded.settings, OWNER) as conn:
        conn.execute("ALTER TABLE journal_lines ALTER COLUMN amount_minor TYPE numeric")

    def must_not_be_called(*args: Any) -> None:
        raise AssertionError("the run went on to bronze")

    monkeypatch.setattr(run_module, "wait_for_checkpoint", must_not_be_called)
    before = main_snapshots(catalog, names)

    result = run_once(recorded)

    assert (result.outcome, result.reason) == (Outcome.BLOCKED, "failed checks: C5")
    assert main_snapshots(catalog, names) == before
    assert checkpoint_ids(recorded) == []
    [record] = records(catalog, names)
    assert (record["state"], record["reason"], record["cursor_lsn"]) == ("blocked", result.reason, 0)
    assert record["checkpoint_id"] is None
    assert json.loads(record["check_results"]) == {
        "C5": [
            {
                "table_name": "journal_lines",
                "column_name": "amount_minor",
                "expected": "bigint NOT NULL",
                "found": "numeric NOT NULL",
            }
        ]
    }


def test_two_runs_apply_what_arrives_in_two_parts(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    rows = bronze_rows()
    middle = end_markers(rows)[18]["lsn"]
    # Cut the stream at one position in the log. Source transactions overlap, so some that end
    # after the cut have events before it: they must wait, and must not lose those events.
    first = [row for row in rows if row["lsn"] <= middle]
    second = [row for row in rows if row["lsn"] > middle]
    open_at_the_cut = {r["source_tx_id"] for r in first} & {r["source_tx_id"] for r in second}
    assert open_at_the_cut
    recorded.commit(first)
    fill_bronze(catalog, names, first)
    assert run_once(recorded).transactions == 19 + 1  # and the checkpoint
    applied = {row["source_tx_id"] for row in end_markers(rows)[:19]}
    assert open_at_the_cut.isdisjoint(applied)

    recorded.commit(rows)
    fill_bronze(catalog, names, second)
    # A redelivery after the first run: the same events again, at new offsets.
    fill_bronze(catalog, names, [{**row, "offset": row["offset"] + 1000} for row in first])
    assert run_once(recorded).transactions == 18 + 1

    assert_silver_equals_the_recording(catalog, names, rows)
    assert [(record["seq"], record["state"]) for record in records(catalog, names)] == [
        (1, "publishing"),
        (2, "complete"),
        (3, "publishing"),
        (4, "complete"),
    ]


def test_an_unbalanced_entry_blocks_the_run_and_main_does_not_move(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    recorded.commit(bronze_rows())
    rows = bronze_rows()
    broken = next(row for row in rows if row["source_table"] == "journal_lines")
    image = json.loads(broken["after"])
    broken["after"] = json.dumps({**image, "amount_minor": image["amount_minor"] + 1})
    fill_bronze(catalog, names, rows)
    before = main_snapshots(catalog, names)

    result = run_once(recorded)

    assert (result.outcome, result.reason) == (Outcome.BLOCKED, "failed checks: I1, I6, I7, S1, S2")
    assert main_snapshots(catalog, names) == before
    assert published(catalog, names.silver_accounts) == []
    [record] = records(catalog, names)
    assert (record["state"], record["cursor_lsn"]) == ("blocked", 0)
    # The source has the right amount, so S1 names the one total and S2 the one account.
    offending = json.loads(record["check_results"])
    assert [row["entry_id"] for row in offending["I1"]] == [image["entry_id"]]
    assert [row["silver"] - row["checkpoint"] for row in offending["S1"]] == [1]
    assert [row["account_id"] for row in offending["S2"]] == [image["account_id"]]
    # The branch is kept for a person to look at.
    assert f"audit_{result.run_id}" in catalog.load_table(names.silver_lines).metadata.refs

    # Bronze still holds the entry, so the next run blocks again. It drops the old branches.
    again = run_once(recorded)
    assert again.outcome is Outcome.BLOCKED
    assert set(catalog.load_table(names.silver_lines).metadata.refs) == {"main", f"audit_{again.run_id}"}


@pytest.mark.parametrize("position", ["middle", "last"])
def test_a_source_transaction_that_never_reached_bronze_blocks_the_run(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, position: str
) -> None:
    """What a replication slot that moved ahead leaves: events and END marker are both absent, so
    nothing in bronze shows a gap, and every check on silver alone passes."""
    rows = bronze_rows()
    posted = {row["source_tx_id"] for row in rows if row["source_table"] == "journal_entries"}
    in_commit_order = [row["source_tx_id"] for row in end_markers(rows) if row["source_tx_id"] in posted]
    lost = in_commit_order[len(in_commit_order) // 2 if position == "middle" else -1]
    lost_lines = [
        json.loads(row["after"])
        for row in rows
        if row["source_tx_id"] == lost and row["source_table"] == "journal_lines"
    ]
    recorded.commit(rows)
    fill_bronze(catalog, names, [row for row in rows if row["source_tx_id"] != lost])
    before = main_snapshots(catalog, names)

    result = run_once(recorded)

    assert (result.outcome, result.reason) == (Outcome.BLOCKED, "failed checks: S1, S2")
    assert main_snapshots(catalog, names) == before
    [record] = records(catalog, names)
    assert (record["state"], record["cursor_lsn"]) == ("blocked", 0)
    assert record["checkpoint_id"] == checkpoint_ids(recorded)[0]
    offending = json.loads(record["check_results"])
    missing = {row["total"]: row["checkpoint"] - row["silver"] for row in offending["S1"]}
    amount = sum(line["amount_minor"] for line in lost_lines if line["side"] == "DEBIT")
    assert missing.pop("lines") == len(lost_lines)
    assert list(missing.values()) == [amount, amount]
    assert {row["account_id"] for row in offending["S2"]} == {line["account_id"] for line in lost_lines}


def test_a_row_that_silver_already_has_blocks_the_run_on_i8(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    recorded.commit(bronze_rows())
    rows = bronze_rows()
    entry_id = json.loads(next(r for r in rows if r["source_table"] == "journal_lines")["after"])["entry_id"]
    images = [json.loads(row["after"]) for row in rows if row["source_table"] == "journal_lines"]
    # What a publish that stopped half way leaves: the lines are on `main`, the cursor is not.
    lines = [image for image in images if image["entry_id"] == entry_id]
    catalog.load_table(names.silver_lines).append(arrow_table(SILVER_LINES, lines))
    fill_bronze(catalog, names, rows)

    result = run_once(recorded)

    # Not I1: an entry whose lines are all there twice is still balanced. S1 and S2 see that silver
    # has more than the source.
    assert (result.outcome, result.reason) == (Outcome.BLOCKED, "failed checks: I8, S1, S2")
    assert len(published(catalog, names.silver_lines)) == len(lines)


@pytest.mark.parametrize("change", ["delete", "snapshot read"])
def test_a_change_the_run_cannot_apply_blocks_it(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, change: str
) -> None:
    recorded.commit(bronze_rows())
    rows = bronze_rows()
    line = next(row for row in rows if row["source_table"] == "journal_lines")
    if change == "delete":
        line.update(op="d", before=line["after"], after=None)
    else:
        # Debezium gives a snapshot read no transaction that ends.
        rows.append({**line, "op": "r", "source_tx_id": 1, "offset": 1000})
    fill_bronze(catalog, names, rows)
    before = main_snapshots(catalog, names)

    result = run_once(recorded)

    assert result.outcome is Outcome.BLOCKED
    assert records(catalog, names)[-1]["reason"] == result.reason
    assert main_snapshots(catalog, names) == before


@pytest.mark.parametrize("table", ["silver_accounts", "silver_lines"])
def test_a_run_that_lost_the_race_records_that_it_was_blocked(
    catalog: Catalog,
    names: LakeNames,
    recorded: RecordedSource,
    monkeypatch: pytest.MonkeyPatch,
    table: str,
) -> None:
    recorded.commit(bronze_rows())
    fill_bronze(catalog, names, bronze_rows())
    raced: str = getattr(names, table)
    after_the_race: dict[str, int] = {}

    def audit_while_another_run_publishes(*args: Any) -> Any:
        checks = audit(*args)
        rows = catalog.load_table(raced).scan(snapshot_id=args[2][raced]).to_arrow()
        catalog.load_table(raced).append(rows)
        after_the_race.update(main_snapshots(catalog, names))
        return checks

    monkeypatch.setattr(run_module, "audit", audit_while_another_run_publishes)
    result = run_once(recorded)

    assert result.outcome is Outcome.BLOCKED
    assert result.reason is not None
    assert "not an ancestor" in result.reason
    # Lines are the last table to be published. The run looked at them before it moved the first,
    # and before it wrote a `publishing` record that no later run could finish.
    assert main_snapshots(catalog, names) == after_the_race
    assert [record["state"] for record in records(catalog, names)] == ["blocked"]


def test_a_publish_rejected_half_way_is_not_recorded_as_blocked(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorded.commit(bronze_rows())
    fill_bronze(catalog, names, bronze_rows())
    before = main_snapshots(catalog, names)

    def reject_the_second_table(table: Table, target: int, published: list[str]) -> None:
        if published:
            raise PublishRejected("rejected", published)
        move_main(table, target, published)

    with monkeypatch.context() as patch:
        patch.setattr(publish_module, "move_main", reject_the_second_table)
        with pytest.raises(PublishRejected) as rejected:
            run_once(recorded)

    # One table has moved, so "blocked" would be wrong. The open record is what the next run needs.
    assert rejected.value.published == [names.silver_accounts]
    [record] = records(catalog, names)
    assert record["state"] == "publishing"
    assert main_snapshots(catalog, names) == before | {names.silver_accounts: record["accounts_snapshot_id"]}


def test_a_second_run_is_refused_while_the_first_is_active(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorded.commit(bronze_rows())
    fill_bronze(catalog, names, bronze_rows())
    before = main_snapshots(catalog, names)

    def audit_while_a_second_run_starts(*args: Any) -> Any:
        # Once only: if the second run were let in, it must not start a third.
        monkeypatch.setattr(run_module, "audit", audit)
        with pytest.raises(AnotherRunIsActive):
            run_once(recorded)
        # It did nothing at all: no checkpoint, no record, and the first run's branches are there.
        assert len(checkpoint_ids(recorded)) == 1
        assert records(catalog, names) == []
        assert main_snapshots(catalog, names) == before
        assert len(catalog.load_table(names.silver_lines).metadata.refs) == 2
        return audit(*args)

    monkeypatch.setattr(run_module, "audit", audit_while_a_second_run_starts)
    assert run_once(recorded).outcome is Outcome.PUBLISHED
    assert_silver_equals_the_recording(catalog, names, bronze_rows())


def drop_the_connection_of_the_run(source: SourceSettings) -> None:
    with connect(source, SUPERUSER, autocommit=True) as conn:
        # Returns once the sessions have ended; there is one, the run's.
        ended = conn.execute(
            "SELECT pg_terminate_backend(pid, 10000) FROM pg_stat_activity "
            "WHERE usename = %s AND datname = current_database()",
            (RUN,),
        ).fetchall()
    assert ended == [(True,)]


@pytest.mark.parametrize("step", ["wait_for_checkpoint", "audit"])
def test_a_run_that_lost_its_lock_does_not_publish_and_the_next_one_does(
    catalog: Catalog,
    names: LakeNames,
    recorded: RecordedSource,
    monkeypatch: pytest.MonkeyPatch,
    step: str,
) -> None:
    recorded.commit(bronze_rows())
    fill_bronze(catalog, names, bronze_rows())
    before = main_snapshots(catalog, names)
    original = getattr(run_module, step)

    def drop_the_connection_first(*args: Any) -> Any:
        drop_the_connection_of_the_run(recorded.settings)
        return original(*args)

    with monkeypatch.context() as patch:
        patch.setattr(run_module, step, drop_the_connection_first)
        result = run_once(recorded)

    # Everything it waited for has arrived, its checks would pass, and it still may not publish.
    assert result.outcome is Outcome.BLOCKED
    assert result.reason is not None
    assert "lock was lost" in result.reason
    assert main_snapshots(catalog, names) == before
    [record] = records(catalog, names)
    assert (record["state"], record["cursor_lsn"]) == ("blocked", 0)
    # A lock that was lost during the long wait is noticed before anything is written: a commit of
    # this run could make one fail in the run that has the lock now.
    branches = set(catalog.load_table(names.silver_lines).metadata.refs) - {"main"}
    assert len(branches) == (1 if step == "audit" else 0)

    assert run_once(recorded).outcome is Outcome.PUBLISHED
    assert_silver_equals_the_recording(catalog, names, bronze_rows())


def test_a_run_gives_up_on_a_writer_that_stays_open_and_lets_the_others_go_on(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    recorded.commit(bronze_rows())
    fill_bronze(catalog, names, bronze_rows())
    before = main_snapshots(catalog, names)
    with connect(recorded.settings, APP) as writer:
        writer.execute("UPDATE accounts SET version = version + 1 WHERE id = 1")
        with pytest.raises(LedgerBusy, match="after 1 s"):
            run_once(recorded)
        # The run's own wait is over, so it no longer holds up a writer of another account.
        with connect(recorded.settings, APP) as another:
            another.execute("SET lock_timeout = '1s'")
            another.execute("UPDATE accounts SET version = version + 1 WHERE id = 2")
            another.rollback()
        writer.rollback()
    assert checkpoint_ids(recorded) == []
    assert records(catalog, names) == []
    assert main_snapshots(catalog, names) == before

    assert run_once(recorded).outcome is Outcome.PUBLISHED
