"""Milestone 3b, second pass, on the fix of the verifier's first finding (commit 56c051e).

The first finding: a journal entry was deleted with two of its three lines, the incident report said
that `resolve` can clear it, and S1 then blocked every run. The fix asks whether every line of the
deleted entry is gone at the checkpoint. It counts the entry's lines "in published silver plus the
run's own changes" (`lines_of_deleted_entries`, `_lines_left`).

Silver does not have every line that the source has. A line whose source transaction is in
quarantine is in Postgres and not in silver, and a line whose deletion is in quarantine is in silver
and not in Postgres. These tests delete entries of both kinds and hold the report to its answer, in
both directions:

- If it says that `resolve` can clear the failure, its commands are run, and the next run must
  publish.
- If it says that `resolve` cannot ("No command helps"), `resolve` is run all the same, and the next
  run must then still be blocked. A lake that one command would have freed is otherwise left
  blocked for good.

The most likely way to get there is an honest one: a person quarantines a broken entry, and
somebody then tidies up the source by deleting it there, and misses a line.

On a lake of the test's own, fed with the recorded change stream. A fault is written to Postgres
with SQL and to the test's bronze as the events that Debezium would send for it.
"""

from __future__ import annotations

from typing import Any

import pytest
from pyiceberg.catalog import Catalog

from lake.applier import run as run_module
from lake.applier.resolve import resolve
from lake.applier.run import Outcome
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, new_lake
from tests.integration.recorded_source import RecordedSource, new_recorded_source
from tests.support import SourceDatabases
from tests.verification.m3b_support import (
    Change,
    Rows,
    commands_to_resolve,
    deliver,
    describe,
    do_what_the_report_says,
    entry_of,
    failed_check,
    lines_of,
    newest_account,
    plain_entries,
    report_of,
    run_once,
    silver_entry_ids,
    write_to_source,
)

Statement = tuple[str, tuple[Any, ...]]

DELETE_LINE = "DELETE FROM journal_lines WHERE id = %s"
DELETE_ENTRY = "DELETE FROM journal_entries WHERE id = %s"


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


def a_capture(rows: Rows) -> tuple[int, dict[str, Any], Rows]:
    """An ordinary capture of the recording that nothing else refers to: its source transaction, its
    entry and its three lines."""
    source_tx = plain_entries(rows)[1]
    entry = entry_of(rows, source_tx)
    assert entry["entry_type"] == "CAPTURE"
    lines = lines_of(rows, entry["id"])
    assert len(lines) == 3
    return source_tx, entry, lines


def delete_in_the_source(recorded: RecordedSource, entry: dict[str, Any], lines: Rows) -> int:
    """One source transaction of a superuser that deletes these lines and then the entry. Returns the
    id under which change capture delivers it."""
    statements: list[Statement] = [(DELETE_LINE, (line["id"],)) for line in lines]
    changes: list[Change] = [("journal_lines", "d", line, None) for line in lines]
    write_to_source(recorded, *statements, (DELETE_ENTRY, (entry["id"],)))
    return deliver(recorded, [*changes, ("journal_entries", "d", entry, None)])


def hold_the_report_to_its_answer(recorded: RecordedSource, source_tx: int, spec_says: bool | None) -> None:
    """Block a run on C4, read what the report says about `resolve`, and find out if it is true."""
    blocked = run_once(recorded)
    assert (blocked.outcome, blocked.reason) == (Outcome.BLOCKED, "failed checks: C4"), describe(blocked)
    report = report_of(blocked)
    c4 = failed_check(report, "C4")
    assert c4["source_transactions"] == [source_tx]

    if c4["resolvable"]:
        assert do_what_the_report_says(recorded, report) == [source_tx]
        after = run_once(recorded)
        assert after.outcome is Outcome.PUBLISHED, (
            f"the report said that `resolve` can clear C4 ({c4['can_resolve']}: {c4['why']}), and after "
            f"its commands the run is {describe(after)}"
        )
        later = run_once(recorded)
        assert later.outcome is Outcome.PUBLISHED, describe(later)
    else:
        assert commands_to_resolve(report) == []
        # "No command helps." Then this one must not help either.
        resolve(recorded.catalog, recorded.names, recorded.settings, source_tx, "against the report")
        after = run_once(recorded)
        assert after.outcome is Outcome.BLOCKED, (
            f"the report said that `resolve` cannot clear C4 ({c4['why']}), and `resolve` cleared it: "
            "the next run published"
        )
    if spec_says is not None:
        assert c4["resolvable"] is spec_says, c4["why"]


@pytest.mark.parametrize(
    ("deleted_lines", "spec_says"),
    [(3, True), (2, None)],
    ids=["with_all_its_lines", "with_two_of_its_three_lines"],
)
def test_an_entry_that_is_in_quarantine_is_deleted_in_the_source(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource, deleted_lines: int, spec_says: bool | None
) -> None:
    """The entry was never in silver: a person resolved its source transaction, and a run that
    completed put it into quarantine. Then it is deleted in the source, whole or in part."""
    rows = bronze_rows()
    quarantined, entry, lines = a_capture(rows)
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    resolve(catalog, names, recorded.settings, quarantined, "a broken entry, as in scenario 3")
    first = run_once(recorded)
    assert first.outcome is Outcome.PUBLISHED, describe(first)
    assert entry["id"] not in silver_entry_ids(catalog, names)

    source_tx = delete_in_the_source(recorded, entry, lines[:deleted_lines])

    hold_the_report_to_its_answer(recorded, source_tx, spec_says)


def test_an_entry_is_deleted_and_the_lines_left_are_those_that_only_the_quarantine_has(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    """The entry is in silver with three lines. Two more lines on it, a balanced pair with its
    counter updates, are in quarantine. Then the entry is deleted with the three lines that silver
    has, and the other two stay in the source without an entry."""
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    assert run_once(recorded).outcome is Outcome.PUBLISHED
    _, entry, lines = a_capture(rows)
    debit = {**lines[0], "id": 9001, "line_no": 4, "side": "DEBIT", "amount_minor": 10}
    credit = {**lines[2], "id": 9002, "line_no": 5, "side": "CREDIT", "amount_minor": 10}
    insert = (
        "INSERT INTO journal_lines (id, entry_id, line_no, account_id, side, amount_minor) "
        "OVERRIDING SYSTEM VALUE VALUES (%s, %s, %s, %s, %s, %s)"
    )
    add = "UPDATE accounts SET balance_minor = balance_minor + 10, version = version + 1 WHERE id = %s"
    accounts = [newest_account(rows, line["account_id"]) for line in (debit, credit)]
    # Both accounts gain: a debit on one whose normal side is debit, a credit on a credit one.
    assert [account["normal_side"] for account in accounts] == ["DEBIT", "CREDIT"]
    write_to_source(
        recorded,
        *((insert, tuple(line[column] for column in line)) for line in (debit, credit)),
        *((add, (account["id"],)) for account in accounts),
    )
    added = deliver(
        recorded,
        [
            ("journal_lines", "c", None, debit),
            ("journal_lines", "c", None, credit),
            *(
                (
                    "accounts",
                    "u",
                    account,
                    account
                    | {"balance_minor": account["balance_minor"] + 10, "version": account["version"] + 1},
                )
                for account in accounts
            ),
        ],
    )
    resolve(catalog, names, recorded.settings, added, "two lines that do not belong to this entry")
    second = run_once(recorded)
    assert second.outcome is Outcome.PUBLISHED, describe(second)
    assert [item.transaction.source_tx_id for item in second.quarantined] == [added]

    source_tx = delete_in_the_source(recorded, entry, lines)

    hold_the_report_to_its_answer(recorded, source_tx, spec_says=None)


def test_an_entry_is_deleted_with_all_the_lines_that_the_source_still_has(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    """One line of the entry was deleted before, in a source transaction that a person resolved and
    that is in quarantine: silver still has the line, the source does not. Then the entry goes, with
    the two lines that were left. SPEC.md excepts "a journal entry that was deleted without all of
    its lines"; this one was deleted with all of them."""
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    assert run_once(recorded).outcome is Outcome.PUBLISHED
    _, entry, lines = a_capture(rows)
    write_to_source(recorded, (DELETE_LINE, (lines[2]["id"],)))
    first_delete = deliver(recorded, [("journal_lines", "d", lines[2], None)])
    blocked = run_once(recorded)
    assert do_what_the_report_says(recorded, report_of(blocked)) == [first_delete]
    cleared = run_once(recorded)
    assert cleared.outcome is Outcome.PUBLISHED, describe(cleared)

    source_tx = delete_in_the_source(recorded, entry, lines[:2])

    hold_the_report_to_its_answer(recorded, source_tx, spec_says=True)
