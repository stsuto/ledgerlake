"""One run on a lake of its own, fed with the recorded change stream. No Kafka and no Postgres:
these tests are about what a run does to silver."""

from __future__ import annotations

import json
from typing import Any

import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.table import Table

from lake.applier import publish as publish_module
from lake.applier import run as run_module
from lake.applier.publish import PublishRejected, move_main
from lake.applier.run import Outcome, run
from lake.applier.run_records import records
from lake.audit.gate import audit
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import SILVER_LINES, LakeNames, arrow_table
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, main_snapshots, new_lake, published

Rows = list[dict[str, Any]]


@pytest.fixture
def catalog(lake_stack: StackSettings) -> Catalog:
    return connect_catalog(lake_stack.lake)


@pytest.fixture
def names(catalog: Catalog) -> LakeNames:
    return new_lake(catalog)


def end_markers(rows: Rows) -> Rows:
    return sorted((row for row in rows if row["op"] == "END"), key=lambda row: row["lsn"])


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


def test_a_run_publishes_every_complete_transaction(catalog: Catalog, names: LakeNames) -> None:
    rows = bronze_rows()
    fill_bronze(catalog, names, rows)

    result = run(catalog, names)

    assert (result.outcome, result.transactions) == (Outcome.PUBLISHED, 37)
    assert_silver_equals_the_recording(catalog, names, rows)
    # The run record names the cursor and exactly the three snapshots that are published.
    publishing, record = records(catalog, names)
    assert (publishing["seq"], publishing["state"], publishing["run_id"]) == (1, "publishing", result.run_id)
    assert (record["seq"], record["state"], record["run_id"]) == (2, "complete", result.run_id)
    assert record["cursor_lsn"] == end_markers(rows)[-1]["lsn"]
    assert main_snapshots(catalog, names) == {
        names.silver_accounts: record["accounts_snapshot_id"],
        names.silver_entries: record["entries_snapshot_id"],
        names.silver_lines: record["lines_snapshot_id"],
    }
    assert json.loads(record["check_results"]) == {"I1": [], "I8": []}


def test_a_second_run_has_nothing_to_apply(catalog: Catalog, names: LakeNames) -> None:
    fill_bronze(catalog, names, bronze_rows())
    run(catalog, names)
    before = main_snapshots(catalog, names)

    assert run(catalog, names).outcome is Outcome.NOTHING_TO_APPLY

    assert main_snapshots(catalog, names) == before
    assert [record["state"] for record in records(catalog, names)] == ["publishing", "complete"]


def test_an_empty_bronze_gives_a_run_nothing_to_do(catalog: Catalog, names: LakeNames) -> None:
    assert run(catalog, names).outcome is Outcome.NOTHING_TO_APPLY


def test_two_runs_apply_what_arrives_in_two_parts(catalog: Catalog, names: LakeNames) -> None:
    rows = bronze_rows()
    middle = end_markers(rows)[18]["lsn"]
    # Cut the stream at one position in the log. Source transactions overlap, so some that end
    # after the cut have events before it: they must wait, and must not lose those events.
    first = [row for row in rows if row["lsn"] <= middle]
    second = [row for row in rows if row["lsn"] > middle]
    open_at_the_cut = {r["source_tx_id"] for r in first} & {r["source_tx_id"] for r in second}
    assert open_at_the_cut
    fill_bronze(catalog, names, first)
    assert run(catalog, names).transactions == 19
    applied = {row["source_tx_id"] for row in end_markers(rows)[:19]}
    assert open_at_the_cut.isdisjoint(applied)

    fill_bronze(catalog, names, second)
    # A redelivery after the first run: the same events again, at new offsets.
    fill_bronze(catalog, names, [{**row, "offset": row["offset"] + 1000} for row in first])
    assert run(catalog, names).transactions == 18

    assert_silver_equals_the_recording(catalog, names, rows)
    assert [(record["seq"], record["state"]) for record in records(catalog, names)] == [
        (1, "publishing"),
        (2, "complete"),
        (3, "publishing"),
        (4, "complete"),
    ]


def test_an_unbalanced_entry_blocks_the_run_and_main_does_not_move(
    catalog: Catalog, names: LakeNames
) -> None:
    rows = bronze_rows()
    broken = next(row for row in rows if row["source_table"] == "journal_lines")
    image = json.loads(broken["after"])
    broken["after"] = json.dumps({**image, "amount_minor": image["amount_minor"] + 1})
    fill_bronze(catalog, names, rows)
    before = main_snapshots(catalog, names)

    result = run(catalog, names)

    assert (result.outcome, result.reason) == (Outcome.BLOCKED, "failed checks: I1")
    assert main_snapshots(catalog, names) == before
    assert published(catalog, names.silver_accounts) == []
    [record] = records(catalog, names)
    assert (record["state"], record["cursor_lsn"]) == ("blocked", 0)
    assert [row["entry_id"] for row in json.loads(record["check_results"])["I1"]] == [image["entry_id"]]
    # The branch is kept for a person to look at.
    assert f"audit_{result.run_id}" in catalog.load_table(names.silver_lines).metadata.refs

    # Bronze still holds the entry, so the next run blocks again. It drops the old branches.
    again = run(catalog, names)
    assert again.outcome is Outcome.BLOCKED
    assert set(catalog.load_table(names.silver_lines).metadata.refs) == {"main", f"audit_{again.run_id}"}


def test_a_row_that_silver_already_has_blocks_the_run_on_i8(catalog: Catalog, names: LakeNames) -> None:
    rows = bronze_rows()
    entry_id = json.loads(next(r for r in rows if r["source_table"] == "journal_lines")["after"])["entry_id"]
    images = [json.loads(row["after"]) for row in rows if row["source_table"] == "journal_lines"]
    # What a publish that stopped half way leaves: the lines are on `main`, the cursor is not.
    lines = [image for image in images if image["entry_id"] == entry_id]
    catalog.load_table(names.silver_lines).append(arrow_table(SILVER_LINES, lines))
    fill_bronze(catalog, names, rows)

    result = run(catalog, names)

    # I8 alone: an entry whose lines are all there twice is still balanced, so I1 passes.
    assert (result.outcome, result.reason) == (Outcome.BLOCKED, "failed checks: I8")
    assert len(published(catalog, names.silver_lines)) == len(lines)


@pytest.mark.parametrize("change", ["delete", "snapshot read"])
def test_a_change_the_run_cannot_apply_blocks_it(catalog: Catalog, names: LakeNames, change: str) -> None:
    rows = bronze_rows()
    line = next(row for row in rows if row["source_table"] == "journal_lines")
    if change == "delete":
        line.update(op="d", before=line["after"], after=None)
    else:
        # Debezium gives a snapshot read no transaction that ends.
        rows.append({**line, "op": "r", "source_tx_id": 1, "offset": 1000})
    fill_bronze(catalog, names, rows)
    before = main_snapshots(catalog, names)

    result = run(catalog, names)

    assert result.outcome is Outcome.BLOCKED
    assert records(catalog, names)[-1]["reason"] == result.reason
    assert main_snapshots(catalog, names) == before


def test_a_run_that_lost_the_race_records_that_it_was_blocked(
    catalog: Catalog, names: LakeNames, monkeypatch: pytest.MonkeyPatch
) -> None:
    fill_bronze(catalog, names, bronze_rows())

    def audit_while_another_run_publishes(*args: Any) -> Any:
        checks = audit(*args)
        catalog.load_table(names.silver_accounts).append(
            catalog.load_table(names.silver_accounts)
            .scan(snapshot_id=args[2][names.silver_accounts])
            .to_arrow()
        )
        return checks

    monkeypatch.setattr(run_module, "audit", audit_while_another_run_publishes)
    result = run(catalog, names)

    assert result.outcome is Outcome.BLOCKED
    assert result.reason is not None
    assert "not an ancestor" in result.reason
    assert published(catalog, names.silver_lines) == []


def test_a_publish_rejected_half_way_is_not_recorded_as_blocked(
    catalog: Catalog, names: LakeNames, monkeypatch: pytest.MonkeyPatch
) -> None:
    fill_bronze(catalog, names, bronze_rows())
    before = main_snapshots(catalog, names)

    def reject_the_second_table(table: Table, target: int, published: list[str]) -> None:
        if published:
            raise PublishRejected("rejected", published)
        move_main(table, target, published)

    with monkeypatch.context() as patch:
        patch.setattr(publish_module, "move_main", reject_the_second_table)
        with pytest.raises(PublishRejected) as rejected:
            run(catalog, names)

    # One table has moved, so "blocked" would be wrong. The open record is what the next run needs.
    assert rejected.value.published == [names.silver_accounts]
    [record] = records(catalog, names)
    assert record["state"] == "publishing"
    assert main_snapshots(catalog, names) == before | {names.silver_accounts: record["accounts_snapshot_id"]}
