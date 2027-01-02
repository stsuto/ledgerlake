"""Milestone 5a, the verifier's evidence row: "on a bronze of the test's own: two source transactions
with one id, which events the run applied, what `resolve` and the report's query show, and the error
with both above the cursor".

The builder's tests publish the older transaction and put the newer one into quarantine. Here it is the
other way round, which no test of the builder's has: the older one is in quarantine, cleared by a person
with `resolve`, when a sound transaction arrives that has its id. Three things could then go wrong, and
each would be silent:

- the old resolution could swallow the new transaction, so that a sound entry never reaches silver;
- the quarantine could count the new transaction's lines, so that S1 expects too little of silver;
- `resolve` could show, or clear, the transaction that is in quarantine already.

The second test is the error with both above the cursor, as a person meets it: through the functions
behind `ledgerlake run` and `ledgerlake resolve`, with their messages and their exit codes, after an
earlier run has moved the cursor off zero. It holds the run to this: no snapshot, no move of `main`, no
record, no resolution and no new branch. Spec 0.13 said "writes nothing to the lake", which this test
showed to be untrue: a run that came before has left its `audit_` branches, and the run that stops
here has dropped them first, in run step 1. Spec 0.14 says what is asserted here.

The bronze and the silver here belong to the test (`LakeNames` with a suffix).
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any

import pytest
from pyiceberg.catalog import Catalog

from lake import cli
from lake.applier import run as run_module
from lake.applier.resolve import ResolveRefused, resolutions, resolve
from lake.applier.run import Outcome, RunResult, run
from lake.applier.run_records import latest_cursor, records
from lake.audit.incident import transaction_query
from lake.bronze.envelope import MARKER_TABLE
from lake.catalog import connect_catalog
from lake.query import connect_lake
from lake.settings import StackSettings
from lake.tables import LakeNames
from source.connection import connect
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, new_lake, published
from tests.integration.recorded_source import RecordedSource, new_recorded_source
from tests.integration.test_quarantine import posted_transactions, unbalance
from tests.support import SUPERUSER, SourceDatabases

Row = dict[str, Any]
Rows = list[Row]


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


def commit_order(rows: Rows) -> list[int]:
    return [tx for _, tx in sorted((row["lsn"], row["source_tx_id"]) for row in rows if row["op"] == "END")]


def end_of(rows: Rows, source_tx_id: int) -> int:
    [lsn] = {row["lsn"] for row in rows if row["op"] == "END" and row["source_tx_id"] == source_tx_id}
    return int(lsn)


def changes_of(rows: Rows, source_tx_id: int) -> Rows:
    return [
        row for row in rows if row["source_tx_id"] == source_tx_id and row["source_table"] != MARKER_TABLE
    ]


def ids_of(rows: Rows, table: str) -> list[Any]:
    return sorted(json.loads(row["after"])["id"] for row in rows if row["source_table"] == table)


def snapshots_and_main(catalog: Catalog, names: LakeNames) -> dict[str, tuple[list[int], int | None]]:
    """Every table of the lake but bronze: each snapshot it has, and the one that `main` is."""
    found = {}
    for name in (*names.silver, names.audit_runs, names.resolutions, names.rejected_events):
        metadata = catalog.load_table(name).metadata
        main = metadata.refs.get("main")
        # Sorted: the catalog does not always list the snapshots of a table in the same order.
        found[name] = (sorted(s.snapshot_id for s in metadata.snapshots), main.snapshot_id if main else None)
    return found


def audit_branches(catalog: Catalog, names: LakeNames) -> dict[str, set[str]]:
    return {name: set(catalog.load_table(name).metadata.refs) - {"main"} for name in names.silver}


def test_a_sound_transaction_with_the_id_of_a_quarantined_one_is_published_whole(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, ask: Callable[[str], Rows]
) -> None:
    rows = bronze_rows()
    posted = posted_transactions(rows)
    older, newer = posted[1], posted[-2]
    unbalance(rows, older)
    order = commit_order(rows)
    early = set(order[: order.index(older) + 1])
    assert newer not in early
    first = [row for row in rows if row["source_tx_id"] in early]
    # The rest of the recording, in which the later transaction has the id of the earlier one.
    second = [
        row | {"source_tx_id": older} if row["source_tx_id"] == newer else row
        for row in rows
        if row["source_tx_id"] not in early
    ]
    older_end, newer_end = end_of(first, older), end_of(second, older)
    assert older_end < newer_end
    of_older, of_newer = changes_of(first, older), changes_of(second, older)
    assert of_older
    assert of_newer
    assert not {row["lsn"] for row in of_older} & {row["lsn"] for row in of_newer}

    # The older one blocks, a person clears it, and the next run puts it into quarantine.
    recorded.commit(first)
    fill_bronze(catalog, names, first)
    blocked = run_once(recorded)
    assert (blocked.outcome, blocked.reason) == (Outcome.BLOCKED, "failed checks: I1, I6")
    assert resolve(catalog, names, recorded.settings, older, "the verifier").end_lsn == older_end
    quarantining = run_once(recorded)
    assert quarantining.outcome is Outcome.PUBLISHED, quarantining.reason
    assert [item.transaction.end_lsn for item in quarantining.quarantined] == [older_end]
    record_before = records(catalog, names)[-1]
    assert json.loads(record_before["quarantined_source_txs"]) == [older]
    cursor = latest_cursor(catalog, names)
    assert cursor > older_end

    # The rest arrives, and the older transaction once more, as after a restart of Debezium.
    recorded.commit(rows)
    fill_bronze(catalog, names, second)
    again = [row | {"offset": row["offset"] + 10_000} for row in first if row["source_tx_id"] == older]
    fill_bronze(catalog, names, again)

    # What `resolve` shows for the id now is the one that waits, and it is not resolved.
    looked = resolve(catalog, names, recorded.settings, older, "only a look", write=False)
    assert looked.end_lsn == newer_end
    assert sum(looked.changes.values()) == len(of_newer)
    assert looked.business_keys == [
        json.loads(row["after"])["business_key"]
        for row in of_newer
        if row["source_table"] == "journal_entries"
    ]
    assert resolutions(catalog, names) == {(older, older_end): "the verifier"}
    # The query of the report and of `resolve`, for each of the two.
    for end_lsn, expected in ((newer_end, of_newer), (older_end, of_older)):
        shown = ask(transaction_query(names, older, end_lsn))
        assert sorted((row["source_table"], row["op"], row["id"]) for row in shown) == sorted(
            (row["source_table"], row["op"], str(json.loads(row["after"])["id"])) for row in expected
        )

    result = run_once(recorded)

    print(
        f"\nid {older}: the older one ends at {older_end}, in quarantine; the newer one ends at {newer_end}"
    )
    print(f"  resolve, before the run: END marker {looked.end_lsn}, {looked.changes}, {looked.business_keys}")
    print(f"  the run: {result.outcome.value}, and it put {len(result.quarantined)} into quarantine")

    # Published, so S1 and S2 have passed: silver is the source less the older transaction, and only it.
    assert result.outcome is Outcome.PUBLISHED, result.reason
    assert result.quarantined == ()
    record = records(catalog, names)[-1]
    assert (record["state"], json.loads(record["quarantined_source_txs"])) == ("complete", [])
    assert record["degraded_accounts"] == record_before["degraded_accounts"]
    failed = [check for check, offending in json.loads(record["check_results"]).items() if offending]
    assert failed == []
    for table, silver in (("journal_entries", names.silver_entries), ("journal_lines", names.silver_lines)):
        in_silver = sorted(row["id"] for row in published(catalog, silver))
        everything = ids_of([row for row in rows if row["source_table"] == table], table)
        quarantined = ids_of(of_older, table)
        assert quarantined, table
        assert set(ids_of(of_newer, table)) <= set(in_silver), f"{table}: the newer one is not whole"
        assert in_silver == sorted(set(everything) - set(quarantined)), table
    # Quarantine holds each event of the older one once, and nothing of the newer one.
    rejected = catalog.load_table(names.rejected_events).scan().to_arrow().to_pylist()
    counted = [row for row in rejected if row["run_id"] == quarantining.run_id]
    assert sorted((row["source_table"], row["lsn"], row["end_lsn"]) for row in counted) == sorted(
        (row["source_table"], row["lsn"], older_end) for row in of_older
    )
    # The blocked run had nothing to reject: what was wrong with the older one, no row contract finds.
    assert {row["run_id"] for row in rejected} == {quarantining.run_id}
    # Nothing waits any more under this id.
    with pytest.raises(ResolveRefused, match="is not waiting to be applied"):
        resolve(catalog, names, recorded.settings, older, "too late", write=False)


def test_both_above_the_cursor_stop_the_commands_with_a_message_and_apply_nothing(
    catalog: Catalog,
    names: LakeNames,
    recorded: RecordedSource,
    lake_stack: StackSettings,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    rows = bronze_rows()
    posted = posted_transactions(rows)
    order = commit_order(rows)
    # Three transactions are published first, so the cursor is not zero. The two with one id come
    # after it, with others between them.
    early = set(order[:3])
    late = [tx for tx in posted if tx not in early]
    one, other = late[0], late[-1]
    assert one != other
    first = [row for row in rows if row["source_tx_id"] in early]
    second = [
        row | {"source_tx_id": one} if row["source_tx_id"] == other else row
        for row in rows
        if row["source_tx_id"] not in early
    ]
    ends = sorted(row["lsn"] for row in second if row["op"] == "END" and row["source_tx_id"] == one)
    assert len(ends) == 2
    recorded.commit(first)
    fill_bronze(catalog, names, first)
    assert run_once(recorded).outcome is Outcome.PUBLISHED
    assert latest_cursor(catalog, names) < ends[0]
    recorded.commit(rows)
    fill_bronze(catalog, names, second)
    before = snapshots_and_main(catalog, names)
    branches_before = audit_branches(catalog, names)
    records_before = records(catalog, names)

    def checkpoints() -> int:
        with connect(recorded.settings, SUPERUSER) as conn:
            row = conn.execute("SELECT count(*) FROM source_checkpoints").fetchone()
        assert row is not None
        return int(row[0])

    checkpoints_before = checkpoints()
    # The commands as the shell starts them, on this test's lake and source.
    monkeypatch.setattr(cli, "LakeNames", lambda: names)
    monkeypatch.setattr(cli, "load_lake_settings", lambda: lake_stack.lake)
    monkeypatch.setattr(cli, "load_stack_settings", lambda: lake_stack)
    monkeypatch.setattr(
        cli,
        "run",
        lambda catalog, names, **_: run(catalog, names, recorded.settings, checkpoint_timeout_seconds=1),
    )
    monkeypatch.setattr(
        cli,
        "resolve",
        lambda catalog, names, _source, tx, reason, write: resolve(
            catalog, names, recorded.settings, tx, reason, write=write
        ),
    )
    capsys.readouterr()

    named = f"have the id {one}; they end at LSN {ends[0]} and {ends[1]}"
    assert cli.main(["run", "--checkpoint-timeout", "1"]) == 1
    output = capsys.readouterr().out
    assert output.startswith("run failed: two source transactions that are not applied yet"), output
    assert named in output
    for arguments in (["--yes"], []):
        assert cli.main(["resolve", "--source-tx", str(one), "--reason", "the verifier", *arguments]) == 1
        output = capsys.readouterr().out
        assert output.startswith("resolve refused: two source transactions"), output
        assert named in output
    # A second run says the same: nothing has moved.
    assert cli.main(["run", "--checkpoint-timeout", "1"]) == 1
    assert named in capsys.readouterr().out
    print(f"\nrun and resolve, both with exit code 1: {named}")

    # No snapshot anywhere, `main` where it was, no record, no resolution, and no new branch.
    assert snapshots_and_main(catalog, names) == before
    assert records(catalog, names) == records_before
    branches_after = audit_branches(catalog, names)
    print(f"  branches before: {branches_before}\n  branches after:  {branches_after}")
    for table, branches in branches_after.items():
        # Every run first drops the branches that the run before it left, and so does a run that then
        # stops here. So there may be fewer branches than before, and never one more. Whether the old
        # ones are gone is left open here: that is run step 1, not this error.
        assert branches <= branches_before[table], table
    assert resolutions(catalog, names) == {}
    # Each of the two runs wrote its checkpoint to the source before it read bronze, and nothing else.
    assert checkpoints() == checkpoints_before + 2
