"""Milestone 3b, the verifier's evidence row: "a blocked run cleared with `resolve`".

SPEC.md, "Blocked runs and quarantine": "The incident report says for each failed check whether
`resolve` can clear it, and names the source transactions to resolve." `resolve` cannot be taken
back, so a "yes" in the report is a promise. These tests hold the report to it. Each one blocks a
run, reads the JSON file of the report, runs every `resolve` command that the report prints and
nothing else, and runs again. If the report said that `resolve` clears the failure, that run has to
publish, and so has the one after it.

The builder's tests check the report's answer against the rules (`tests/unit/test_incident.py`),
and two real faults from end to end (scenario 3 and `test_missing_counters.py`). None of them
resolves a C4 failure, and none blocks a run with two faults that both need `resolve`.

On a lake of the test's own, fed with the recorded change stream. A fault is written to Postgres
with SQL and to the test's bronze as the events that Debezium would send for it.
"""

from __future__ import annotations

import uuid
from collections.abc import Callable
from typing import Any, NamedTuple

import pytest
from pyiceberg.catalog import Catalog

from lake.applier import run as run_module
from lake.applier.resolve import resolve
from lake.applier.run import Outcome
from lake.applier.run_records import records
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from source.connection import APP, connect
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, main_snapshots, new_lake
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
    unbalance,
    without,
    write_to_source,
)

Statement = tuple[str, tuple[Any, ...]]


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


def publish_the_recording(recorded: RecordedSource) -> Rows:
    """Postgres and silver both hold the whole recorded ledger, and the first run has published."""
    rows = bronze_rows()
    recorded.commit(rows)
    fill_bronze(recorded.catalog, recorded.names, rows)
    first = run_once(recorded)
    assert first.outcome is Outcome.PUBLISHED, describe(first)
    return rows


class Fault(NamedTuple):
    """One source transaction of a superuser that breaks the rules of the source."""

    statements: list[Statement]  # what it does in Postgres
    changes: list[Change]  # what change capture sends for it


def capture(rows: Rows) -> tuple[dict[str, Any], Rows]:
    """An ordinary capture of the recording that nothing else refers to: its entry and three lines."""
    entry = entry_of(rows, plain_entries(rows)[1])
    assert entry["entry_type"] == "CAPTURE"
    lines = lines_of(rows, entry["id"])
    assert len(lines) == 3
    return entry, lines


def a_line_deleted(rows: Rows) -> Fault:
    _, lines = capture(rows)
    line = lines[2]
    return Fault(
        [("DELETE FROM journal_lines WHERE id = %s", (line["id"],))],
        [("journal_lines", "d", line, None)],
    )


def a_line_changed(rows: Rows) -> Fault:
    _, lines = capture(rows)
    line = lines[1]
    smaller = line | {"amount_minor": line["amount_minor"] - 7}
    return Fault(
        [("UPDATE journal_lines SET amount_minor = %s WHERE id = %s", (smaller["amount_minor"], line["id"]))],
        [("journal_lines", "u", line, smaller)],
    )


def an_account_given_to_another_merchant(rows: Rows) -> Fault:
    _, lines = capture(rows)
    account = newest_account(rows, lines[1]["account_id"])
    assert account["code"] == "MERCHANT_PAYABLE"
    moved = account | {"merchant_id": str(uuid.uuid4())}
    return Fault(
        [("UPDATE accounts SET merchant_id = %s WHERE id = %s", (moved["merchant_id"], account["id"]))],
        [("accounts", "u", account, moved)],
    )


def an_account_deleted(rows: Rows) -> Fault:
    _, lines = capture(rows)
    account = newest_account(rows, lines[1]["account_id"])
    return Fault(
        [("DELETE FROM accounts WHERE id = %s", (account["id"],))],
        [("accounts", "d", account, None)],
    )


def an_entry_deleted_with_all_its_lines(rows: Rows) -> Fault:
    entry, lines = capture(rows)
    return Fault(
        [
            ("DELETE FROM journal_lines WHERE id = %s", (lines[0]["id"],)),
            ("DELETE FROM journal_lines WHERE id = %s", (lines[1]["id"],)),
            ("DELETE FROM journal_lines WHERE id = %s", (lines[2]["id"],)),
            ("DELETE FROM journal_entries WHERE id = %s", (entry["id"],)),
        ],
        [*(("journal_lines", "d", line, None) for line in lines), ("journal_entries", "d", entry, None)],
    )


def an_entry_deleted_with_two_of_its_three_lines(rows: Rows) -> Fault:
    entry, lines = capture(rows)
    return Fault(
        [
            ("DELETE FROM journal_lines WHERE id = %s", (lines[0]["id"],)),
            ("DELETE FROM journal_lines WHERE id = %s", (lines[1]["id"],)),
            ("DELETE FROM journal_entries WHERE id = %s", (entry["id"],)),
        ],
        [*(("journal_lines", "d", line, None) for line in lines[:2]), ("journal_entries", "d", entry, None)],
    )


def an_entry_deleted_and_its_lines_left(rows: Rows) -> Fault:
    entry, _ = capture(rows)
    return Fault(
        [("DELETE FROM journal_entries WHERE id = %s", (entry["id"],))],
        [("journal_entries", "d", entry, None)],
    )


def an_entry_moved_to_another_currency(rows: Rows) -> Fault:
    entry, _ = capture(rows)
    other = entry | {"currency": "USD" if entry["currency"] != "USD" else "EUR"}
    return Fault(
        [("UPDATE journal_entries SET currency = %s WHERE id = %s", (other["currency"], entry["id"]))],
        [("journal_entries", "u", entry, other)],
    )


# What SPEC.md says about each: "C4: Yes, with two exceptions, which S1 could not account for
# afterwards: a truncate, because it has no row images, and a journal entry that was deleted without
# its lines or whose currency was changed". None where the table does not decide it: the report may
# then say either, as long as it is true.
ILLEGAL_CHANGES: list[tuple[Callable[[Rows], Fault], bool | None]] = [
    (a_line_deleted, True),
    (a_line_changed, True),
    (an_account_given_to_another_merchant, True),
    (an_account_deleted, True),
    (an_entry_deleted_with_all_its_lines, True),
    (an_entry_deleted_with_two_of_its_three_lines, None),
    (an_entry_deleted_and_its_lines_left, False),
    (an_entry_moved_to_another_currency, False),
]


@pytest.mark.parametrize(
    ("fault", "spec_says"), ILLEGAL_CHANGES, ids=[fault.__name__ for fault, _ in ILLEGAL_CHANGES]
)
def test_an_illegal_change_that_the_report_calls_clearable_is_cleared_by_resolve(
    catalog: Catalog,
    names: LakeNames,
    recorded: RecordedSource,
    fault: Callable[[Rows], Fault],
    spec_says: bool | None,
) -> None:
    rows = publish_the_recording(recorded)
    before = main_snapshots(catalog, names)
    statements, changes = fault(rows)
    write_to_source(recorded, *statements)
    source_tx = deliver(recorded, changes)

    blocked = run_once(recorded)

    assert (blocked.outcome, blocked.reason) == (Outcome.BLOCKED, "failed checks: C4")
    assert main_snapshots(catalog, names) == before
    report = report_of(blocked)
    c4 = failed_check(report, "C4")
    assert c4["source_transactions"] == [source_tx]
    if spec_says is not None:
        assert c4["resolvable"] is spec_says, c4["why"]
    if not c4["resolvable"]:
        # Then it must not hand out a command either.
        assert commands_to_resolve(report) == []
        assert report["source_transactions_to_look_at"] == []
        return

    assert do_what_the_report_says(recorded, report) == [source_tx]
    after_resolve = run_once(recorded)

    # The promise. A run that is blocked here is blocked for good: the resolution cannot be taken
    # back, and the report of the first run said that it would help.
    assert after_resolve.outcome is Outcome.PUBLISHED, (
        f"the report said that `resolve` can clear C4 ({c4['can_resolve']}: {c4['why']}), and after "
        f"its commands the run is {describe(after_resolve)}"
    )
    assert [item.transaction.source_tx_id for item in after_resolve.quarantined] == [source_tx]
    # The illegal change was not applied: silver has what it had.
    assert silver_entry_ids(catalog, names) == {entry_of(rows, tx)["id"] for tx in entries_in(rows)}
    # And the quarantine still explains the difference when a later run did not make it.
    later = run_once(recorded)
    assert later.outcome is Outcome.PUBLISHED, describe(later)


def entries_in(rows: Rows) -> list[int]:
    return sorted({row["source_tx_id"] for row in rows if row["source_table"] == "journal_entries"})


def test_two_faults_in_one_run_are_both_named_and_both_have_to_be_resolved(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    """Two unbalanced entries, in two source transactions of one run. Resolving one of them must
    not clear the other, and the second report must name only the one that is left."""
    rows = bronze_rows()
    first, second = plain_entries(rows)[2], plain_entries(rows)[5]
    unbalance(rows, first)
    unbalance(rows, second)
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)
    before = main_snapshots(catalog, names)

    blocked = run_once(recorded)

    assert (blocked.outcome, blocked.reason) == (Outcome.BLOCKED, "failed checks: I1, I6")
    report = report_of(blocked)
    assert failed_check(report, "I1")["source_transactions"] == [first, second]
    assert failed_check(report, "I1")["resolvable"] is True
    assert sorted(commands_to_resolve(report)) == sorted([first, second])
    assert sorted(found["source_tx_id"] for found in report["source_transactions_to_look_at"]) == sorted(
        [first, second]
    )

    resolve(catalog, names, recorded.settings, first, "one of two")
    still_blocked = run_once(recorded)

    assert still_blocked.outcome is Outcome.BLOCKED, "one of two unbalanced entries was resolved"
    assert main_snapshots(catalog, names) == before
    second_report = report_of(still_blocked)
    assert failed_check(second_report, "I1")["source_transactions"] == [second]
    assert commands_to_resolve(second_report) == [second]
    # The first one is set aside, and the report of this run says so.
    assert [(row["source_tx_id"], row["rejected_by"]) for row in second_report["quarantined"]] == [
        (first, "resolve")
    ]

    assert do_what_the_report_says(recorded, second_report) == [second]
    published = run_once(recorded)

    assert published.outcome is Outcome.PUBLISHED, describe(published)
    assert {item.transaction.source_tx_id for item in published.quarantined} == {first, second}
    everything = {entry_of(rows, tx)["id"] for tx in entries_in(rows)}
    assert silver_entry_ids(catalog, names) == everything - {
        entry_of(rows, first)["id"],
        entry_of(rows, second)["id"],
    }
    later = run_once(recorded)
    assert later.outcome is Outcome.PUBLISHED, describe(later)


def test_a_counter_moved_without_an_entry_is_named_by_i7_and_cleared(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    """`ledger_app` may update the three counters of any account, and nothing in the database ties
    a balance to its lines. Here it adds to the balance of a platform account, in an ordinary
    session, with no entry. I7 has to name that transaction, and `resolve` has to clear it."""
    rows = publish_the_recording(recorded)
    bank = newest_account(rows, 4)
    assert (bank["code"], bank["currency"]) == ("BANK_CASH", "EUR")
    moved = bank | {"balance_minor": bank["balance_minor"] + 500, "version": bank["version"] + 1}
    with connect(recorded.settings, APP) as app:
        app.execute(
            "UPDATE accounts SET balance_minor = balance_minor + 500, version = version + 1 WHERE id = 4"
        )
    source_tx = deliver(recorded, [("accounts", "u", bank, moved)])

    blocked = run_once(recorded)

    assert (blocked.outcome, blocked.reason) == (Outcome.BLOCKED, "failed checks: I7, S2")
    report = report_of(blocked)
    assert failed_check(report, "I7")["source_transactions"] == [source_tx]
    assert {check["check"]: check["resolvable"] for check in report["failed_checks"]} == {
        "I7": True,
        "S2": True,
    }
    assert do_what_the_report_says(recorded, report) == [source_tx]

    published = run_once(recorded)

    assert published.outcome is Outcome.PUBLISHED, describe(published)
    record = records(catalog, names)[-1]
    assert record["quarantined_source_txs"] == f"[{source_tx}]"
    assert record["degraded_accounts"] == "[4]"


def test_a_source_transaction_lost_on_accounts_that_are_all_degraded_still_blocks(
    catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    """A quarantine switches S2 off for the accounts it touches. It must not switch off the notice
    that change capture lost a source transaction on exactly those accounts: S1 is then the only
    check left, and `resolve` must not be offered for it."""
    rows = bronze_rows()
    captures = [tx for tx in plain_entries(rows) if entry_of(rows, tx)["entry_type"] == "CAPTURE"]
    by_accounts: dict[frozenset[int], list[int]] = {}
    for tx in captures:
        accounts = frozenset(line["account_id"] for line in lines_of(rows, entry_of(rows, tx)["id"]))
        by_accounts.setdefault(accounts, []).append(tx)
    # Two captures on the same three accounts: the first goes to quarantine, the last is lost.
    quarantined, *_, lost = next(found for found in by_accounts.values() if len(found) >= 2)
    recorded.commit(rows)
    fill_bronze(catalog, names, without(rows, {lost}))
    resolve(catalog, names, recorded.settings, quarantined, "to degrade its three accounts")

    result = run_once(recorded)

    assert result.outcome is Outcome.BLOCKED, "a source transaction was lost, and the run published"
    report = report_of(result)
    assert [check["check"] for check in report["failed_checks"]] == ["S1"]
    assert failed_check(report, "S1")["resolvable"] is False
    assert commands_to_resolve(report) == []
    touched = sorted(line["account_id"] for line in lines_of(rows, entry_of(rows, lost)["id"]))
    assert report["degraded_accounts"] == touched
