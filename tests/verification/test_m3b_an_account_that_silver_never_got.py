"""Milestone 3b: C3 across runs, and what S2 still asks of an account that the quarantine touches.

A merchant's account is opened in a source transaction of its own, before the first entry on it.
If silver never gets that account, every later entry of the merchant has a line on an account that
does not exist, fails C3 and goes to quarantine, in this run and in every later one. That is right
when the opening itself is in quarantine. It is wrong when change capture lost the opening: the
quarantine would then swallow the merchant's whole history, S1 would be satisfied, and nothing
would say that the pipeline dropped a source transaction.

SPEC.md, "Blocked runs and quarantine": "an account that the source has and silver lacks fails S2,
unless its opening is in quarantine." The builder shows both halves with the check's SQL on small
tables (`tests/unit/test_quarantine_accounting.py`). Here a real run meets them, with the entries
of the merchant spread over two runs.

On a lake of the test's own, fed with the recorded change stream.
"""

from __future__ import annotations

import json

import pytest
from pyiceberg.catalog import Catalog

from lake.applier import run as run_module
from lake.applier.resolve import resolve
from lake.applier.run import Outcome
from lake.applier.run_records import records
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, main_snapshots, new_lake, published
from tests.integration.recorded_source import RecordedSource, new_recorded_source
from tests.support import SourceDatabases
from tests.verification.m3b_support import (
    Rows,
    commands_to_resolve,
    describe,
    entry_of,
    entry_rows,
    failed_check,
    image,
    in_commit_order,
    report_of,
    run_once,
    silver_entry_ids,
    without,
)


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


def a_busy_merchant(rows: Rows) -> tuple[int, int, list[int]]:
    """A merchant's account, the source transaction that opened it, and those that post to it, in
    commit order. The merchant with the most entries, none of which a reversal has to do with."""
    entries = {image(row)["id"]: (row["source_tx_id"], image(row)) for row in entry_rows(rows)}
    reversals = [entry for _, entry in entries.values() if entry["reverses_entry_id"]]
    in_a_reversal = {entry["id"] for entry in reversals} | {entry["reverses_entry_id"] for entry in reversals}
    openings = {
        image(row)["id"]: row["source_tx_id"]
        for row in rows
        if (row["source_table"], row["op"]) == ("accounts", "c") and image(row)["merchant_id"] is not None
    }
    posting: dict[int, set[int]] = {account: set() for account in openings}
    left_out = set()
    for line in (image(row) for row in rows if row["source_table"] == "journal_lines"):
        if line["account_id"] in openings:
            posting[line["account_id"]].add(entries[line["entry_id"]][0])
            if line["entry_id"] in in_a_reversal:
                left_out.add(line["account_id"])
    account = max(posting.keys() - left_out, key=lambda found: (len(posting[found]), found))
    assert len(posting[account]) >= 3
    order = in_commit_order(rows)
    return account, openings[account], sorted(posting[account], key=order.index)


def cut_after(rows: Rows, source_tx_id: int) -> tuple[Rows, Rows]:
    """The stream up to and including the commit of this source transaction, and the rest."""
    cut = next(row["lsn"] for row in rows if row["op"] == "END" and row["source_tx_id"] == source_tx_id)
    ends = {row["source_tx_id"]: row["lsn"] for row in rows if row["op"] == "END"}
    return (
        [row for row in rows if ends[row["source_tx_id"]] <= cut],
        [row for row in rows if ends[row["source_tx_id"]] > cut],
    )


def test_an_account_whose_opening_is_in_quarantine_takes_its_entries_along_in_every_later_run(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    rows = bronze_rows()
    account, opening, posting = a_busy_merchant(rows)
    first, rest = cut_after(rows, posting[0])
    recorded.commit(first)
    fill_bronze(catalog, names, first)
    resolve(catalog, names, recorded.settings, opening, "the merchant was opened by mistake")

    first_run = run_once(recorded)

    assert first_run.outcome is Outcome.PUBLISHED, describe(first_run)
    assert [(item.transaction.source_tx_id, item.rejected_by) for item in first_run.quarantined] == [
        (opening, "resolve"),
        (posting[0], "C3"),
    ]
    assert account not in {row["id"] for row in published(catalog, names.silver_accounts)}

    # The second run finds the account neither in published silver nor in its own transactions.
    recorded.commit(rows)
    fill_bronze(catalog, names, rest)
    second_run = run_once(recorded)

    assert second_run.outcome is Outcome.PUBLISHED, describe(second_run)
    assert [(item.transaction.source_tx_id, item.rejected_by) for item in second_run.quarantined] == [
        (tx, "C3") for tx in posting[1:]
    ]
    assert all(f"account {account} does not exist" in item.reason for item in second_run.quarantined)
    everything = {image(row)["id"] for row in rows if row["source_table"] == "journal_entries"}
    of_the_merchant = {entry_of(rows, tx)["id"] for tx in posting}
    assert silver_entry_ids(catalog, names) == everything - of_the_merchant
    record = records(catalog, names)[-1]
    assert account in json.loads(record["degraded_accounts"])
    assert json.loads(record["check_results"])["S2"] == []
    assert account not in {row["id"] for row in published(catalog, names.silver_accounts)}

    later = run_once(recorded)
    assert later.outcome is Outcome.PUBLISHED, describe(later)


def test_an_account_whose_opening_was_lost_blocks_the_run_although_its_entries_are_quarantined(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    rows = bronze_rows()
    account, opening, posting = a_busy_merchant(rows)
    recorded.commit(rows)
    fill_bronze(catalog, names, without(rows, {opening}))
    before = main_snapshots(catalog, names)

    result = run_once(recorded)

    assert result.outcome is Outcome.BLOCKED, (
        f"change capture lost the opening of account {account}, {len(posting)} entries went to "
        "quarantine because of it, and the run published"
    )
    assert main_snapshots(catalog, names) == before
    assert [(item.transaction.source_tx_id, item.rejected_by) for item in result.quarantined] == [
        (tx, "C3") for tx in posting
    ]
    report = report_of(result)
    assert [check["check"] for check in report["failed_checks"]] == ["S2"]
    s2 = failed_check(report, "S2")
    assert [found["row"]["account_id"] for found in s2["offending"]] == [account]
    # Nothing is wrong with the data, so there is nothing to resolve.
    assert s2["resolvable"] is False
    assert commands_to_resolve(report) == []
