"""The gate when source transactions are in quarantine: they are in the source and not in silver.

Silver and the applied entries are the small ledger of test_audit_checks.py. Each test puts one more
source transaction in quarantine and gives the checkpoint that Postgres would then have.
"""

from __future__ import annotations

from typing import Any

import pytest

from lake.applier.assembly import ChangeEvent, SourceTransaction
from lake.applier.checkpoint import Checkpoint, Totals
from tests.unit.test_audit_checks import (
    ACCOUNTS,
    APPLIED,
    ENTRIES,
    LINES,
    Row,
    Rows,
    account,
    by_name,
    change,
    checkpoint,
    counter,
    entry,
    failed,
    inserts,
    line,
    merchant,
    run_audit,
    total,
    transaction,
)

BALANCES = {1: 50, 2: 50, 3: 0}
EUR = Totals(150, 150)


def quarantine(*events: ChangeEvent) -> SourceTransaction:
    return transaction(12, *events)


def new_entry(row: Row, *lines: Row) -> list[ChangeEvent]:
    return [*inserts("journal_entries", [row]), *inserts("journal_lines", list(lines))]


def s1(at: Checkpoint, *quarantined: SourceTransaction) -> Rows:
    audit = run_audit(ACCOUNTS, ENTRIES, LINES, at, APPLIED, quarantined)
    return by_name(audit)["S1"].offending


# An entry c between accounts 1 and 2 that was not applied, with its counter updates.
ENTRY_C = quarantine(
    *new_entry(entry("c"), line(6, "c", 1, "DEBIT", 7), line(7, "c", 2, "CREDIT", 7)),
    counter(ACCOUNTS[0], 50, 57),
    counter(ACCOUNTS[1], 50, 57),
)
WITH_C = checkpoint(7, {"EUR": Totals(157, 157)}, {1: 57, 2: 57, 3: 0})


def test_every_check_passes_when_the_quarantine_explains_the_difference() -> None:
    audit = run_audit(ACCOUNTS, ENTRIES, LINES, WITH_C, APPLIED, [ENTRY_C])
    assert failed(by_name(audit)) == []
    assert audit.degraded_accounts == [1, 2]


def test_without_the_quarantine_the_same_numbers_fail() -> None:
    assert failed(by_name(run_audit(ACCOUNTS, ENTRIES, LINES, WITH_C, APPLIED))) == ["S1", "S2"]


def test_s1_still_finds_a_line_that_is_missing_besides_the_quarantine() -> None:
    audit = run_audit(ACCOUNTS, ENTRIES, LINES[:4], WITH_C, APPLIED, [ENTRY_C])
    assert by_name(audit)["S1"].offending == [
        total("EUR credits", 100, 157, 7),
        total("lines", 4, 7, 2),
    ]


def test_s1_fails_a_quarantined_transaction_that_was_applied_all_the_same() -> None:
    lines = [*LINES, line(6, "c", 1, "DEBIT", 7), line(7, "c", 2, "CREDIT", 7)]
    audit = run_audit(ACCOUNTS, [*ENTRIES, entry("c")], lines, WITH_C, APPLIED, [ENTRY_C])
    assert by_name(audit)["S1"].offending == [
        total("EUR credits", 157, 157, 7),
        total("EUR debits", 157, 157, 7),
        total("lines", 7, 7, 2),
    ]


def test_s1_adds_up_several_quarantined_transactions() -> None:
    entry_d = transaction(
        13, *new_entry(entry("d"), line(8, "d", 1, "DEBIT", 1), line(9, "d", 2, "CREDIT", 1))
    )
    assert s1(checkpoint(9, {"EUR": Totals(158, 158)}, BALANCES), ENTRY_C, entry_d) == []


def test_s1_a_currency_that_only_the_quarantine_has() -> None:
    usd = quarantine(*new_entry(entry("c", "USD"), line(6, "c", 3, "DEBIT", 9), line(7, "c", 3, "CREDIT", 9)))
    assert s1(checkpoint(7, {"EUR": EUR, "USD": Totals(9, 9)}, BALANCES), usd) == []
    # Not in the checkpoint either: the transaction is in quarantine and the source has no such line.
    assert s1(checkpoint(7, {"EUR": EUR}, BALANCES), usd) == [
        total("USD credits", None, None, 9),
        total("USD debits", None, None, 9),
    ]


def test_s1_a_quarantined_line_that_was_written_and_deleted_again_counts_nothing() -> None:
    lines = [line(6, "c", 3, "DEBIT", 9), line(7, "c", 3, "CREDIT", 9)]
    written = transaction(12, *new_entry(entry("c", "USD"), *lines))
    deleted = transaction(13, *(change("journal_lines", row, None) for row in lines))
    assert s1(checkpoint(5, {"EUR": EUR}, BALANCES), written, deleted) == []


def test_s1_a_deleted_line_is_still_in_silver_and_not_in_the_source() -> None:
    # The entry of the line is in silver, from an earlier run. The currency comes from there.
    deleted = quarantine(change("journal_lines", LINES[4], None))
    assert s1(checkpoint(4, {"EUR": Totals(150, 100)}, BALANCES), deleted) == []
    assert s1(checkpoint(5, {"EUR": EUR}, BALANCES), deleted) == [
        total("EUR credits", 150, 150, -50),
        total("lines", 5, 5, -1),
    ]


def test_s1_a_changed_line_counts_as_its_old_image_deleted_and_its_new_one_inserted() -> None:
    changed = quarantine(change("journal_lines", LINES[4], LINES[4] | {"amount_minor": 53}))
    assert s1(checkpoint(5, {"EUR": Totals(150, 153)}, BALANCES), changed) == []
    other_side = quarantine(change("journal_lines", LINES[4], LINES[4] | {"side": "DEBIT"}))
    assert s1(checkpoint(5, {"EUR": Totals(200, 100)}, BALANCES), other_side) == []


def test_s1_a_line_without_an_entry_counts_as_a_line_and_in_no_total() -> None:
    # The checkpoint counts the lines alone, and joins the entries for the totals.
    orphan = quarantine(*inserts("journal_lines", [line(6, "nowhere", 1, "DEBIT", 7)]))
    assert s1(checkpoint(6, {"EUR": EUR}, BALANCES), orphan) == []


def test_s1_an_entry_that_is_known_twice_does_not_multiply_its_lines() -> None:
    # Entry b is in silver, and its row is in quarantine twice as well: once new, once changed.
    b_again = [
        *inserts("journal_entries", ENTRIES[1:]),
        change("journal_entries", ENTRIES[1], ENTRIES[1] | {"metadata": '{"a": 1}'}),
    ]
    more = quarantine(*b_again, *inserts("journal_lines", [line(6, "b", 1, "DEBIT", 7)]))
    assert s1(checkpoint(6, {"EUR": Totals(157, 150)}, BALANCES), more) == []


def test_s1_counts_a_deleted_line_in_the_currency_that_silver_has() -> None:
    """Entry b was changed from EUR to CHF, which sorts first, and then lost all its lines."""
    changed = quarantine(
        change("journal_entries", ENTRIES[1], ENTRIES[1] | {"currency": "CHF"}),
        *(change("journal_lines", row, None) for row in LINES[3:]),
    )
    assert s1(checkpoint(3, {"EUR": Totals(100, 100)}, BALANCES), changed) == []


def test_s1_subtracts_amounts_that_do_not_fit_in_64_bits() -> None:
    big = 2**63 - 1
    lines = [line(n, "c", 1, "DEBIT", big) for n in (6, 7)] + [line(n, "c", 2, "CREDIT", big) for n in (8, 9)]
    huge = quarantine(*new_entry(entry("c"), *lines))
    exact = Totals(2 * big + 150, 2 * big + 150)
    assert s1(checkpoint(9, {"EUR": exact}, BALANCES), huge) == []
    assert s1(checkpoint(9, {"EUR": exact._replace(credits=2 * big + 149)}, BALANCES), huge) == [
        total("EUR credits", 150, 2 * big + 149, 2 * big)
    ]


def degraded(*events: ChangeEvent, balances: dict[int, int] = BALANCES) -> list[int]:
    at = checkpoint(5, {"EUR": EUR}, balances)
    return run_audit(ACCOUNTS, ENTRIES, LINES, at, APPLIED, [quarantine(*events)]).degraded_accounts


@pytest.mark.parametrize(
    ("event", "accounts"),
    [
        (change("journal_lines", None, line(6, "c", 1, "DEBIT", 7)), [1]),
        (change("journal_lines", LINES[4], None), [1]),
        # A line that moved from account 1 to account 3 leaves both wrong.
        (change("journal_lines", LINES[4], LINES[4] | {"account_id": 3}), [1, 3]),
        (counter(ACCOUNTS[1], 50, 60), [2]),
        (change("accounts", ACCOUNTS[2], None), [3]),
        # So does an account that got another id: silver keeps the old one.
        (change("accounts", ACCOUNTS[2], ACCOUNTS[2] | {"id": 2}), [2, 3]),
        (change("journal_entries", None, entry("c")), []),
    ],
    ids=["new line", "deleted line", "moved line", "update", "deleted account", "new id", "entry only"],
)
def test_the_accounts_that_a_quarantined_change_touches_are_degraded(
    event: ChangeEvent, accounts: list[int]
) -> None:
    assert degraded(event) == accounts


def test_an_account_that_exists_nowhere_is_not_degraded() -> None:
    # The missing-account fault: one line on account -1, one on an account that is there.
    lines = [line(6, "c", -1, "DEBIT", 7), line(7, "c", 1, "CREDIT", 7)]
    assert degraded(*new_entry(entry("c"), *lines)) == [1]


def test_s2_skips_an_account_whose_opening_is_in_quarantine() -> None:
    # Postgres has account 4, so the checkpoint does. Silver never got it.
    opening = change("accounts", None, account(4))
    at = checkpoint(5, {"EUR": EUR}, BALANCES | {4: 0})
    audit = run_audit(ACCOUNTS, ENTRIES, LINES, at, APPLIED, [quarantine(opening)])
    assert audit.degraded_accounts == [4]
    assert failed(by_name(audit)) == []


def test_s2_finds_an_account_whose_opening_was_lost_although_the_quarantine_touches_it() -> None:
    """Change capture lost the source transaction that opened account 4. What was posted to it later
    fails C3 and is in quarantine, so S1 is satisfied, and nothing else shows the loss."""
    posted = quarantine(
        *new_entry(entry("c"), line(6, "c", 1, "DEBIT", 7), line(7, "c", 4, "CREDIT", 7)),
        change("accounts", account(4), account(4, balance=7)),
    )
    at = checkpoint(7, {"EUR": Totals(157, 157)}, {1: 57, 2: 50, 3: 0, 4: 7})
    results = by_name(run_audit(ACCOUNTS, ENTRIES, LINES, at, APPLIED, [posted]))
    assert failed(results) == ["S2"]
    assert [row["account_id"] for row in results["S2"].offending] == [4]


def test_s2_skips_an_account_whose_deletion_is_in_quarantine() -> None:
    at = checkpoint(5, {"EUR": EUR}, {1: 50, 2: 50})
    deletion = quarantine(change("accounts", ACCOUNTS[2], None))
    audit = run_audit(ACCOUNTS, ENTRIES, LINES, at, APPLIED, [deletion])
    assert failed(by_name(audit)) == []


@pytest.mark.parametrize(
    ("others", "offending"),
    [({3: 1}, 3), ({3: 0, 4: 0}, 4), ({}, 3)],
    ids=["another balance", "missing in silver", "missing in the source"],
)
def test_s2_still_checks_every_account_that_is_not_degraded(others: dict[int, int], offending: int) -> None:
    at = checkpoint(7, {"EUR": Totals(157, 157)}, {1: 57, 2: 57} | others)
    results = by_name(run_audit(ACCOUNTS, ENTRIES, LINES, at, APPLIED, [ENTRY_C]))
    assert failed(results) == ["S2"]
    assert [row["account_id"] for row in results["S2"].offending] == [offending]


# Merchant 2 was paid 80 from a capture of 100 that is in quarantine: its lines in silver say -80.
PAYOUT = [line(1, "a", 2, "DEBIT", 80), line(2, "a", 1, "CREDIT", 80)]
CAPTURE = quarantine(
    *new_entry(entry("b"), line(3, "b", 1, "DEBIT", 100), line(4, "b", 2, "CREDIT", 100)),
)


def i5(quarantined: list[SourceTransaction]) -> Rows:
    accounts = [ACCOUNTS[0], merchant(2, balance=20), merchant(4)]
    lines = [*PAYOUT, line(5, "a", 4, "DEBIT", 1)]
    audit = run_audit(accounts, ENTRIES[:1], lines, checkpoint(5, {}, {}), (), quarantined)
    return by_name(audit)["I5"].offending


def test_i5_skips_a_degraded_account_and_no_other() -> None:
    assert [row["account_id"] for row in i5([])] == [2, 4]
    assert [row["account_id"] for row in i5([CAPTURE])] == [4]


@pytest.mark.parametrize("account_id", [None, "x"])
def test_a_quarantined_line_with_no_usable_account_does_not_switch_a_check_off(account_id: Any) -> None:
    # In SQL, `NOT IN` a list with a NULL in it is never true: one NULL among the degraded accounts,
    # and I5 and S2 would pass whatever silver holds.
    malformed = quarantine(
        change("journal_lines", None, line(6, "c", 1, "DEBIT", 7) | {"account_id": account_id})
    )
    assert [row["account_id"] for row in i5([malformed])] == [2, 4]
    at = checkpoint(6, {"EUR": EUR}, {1: 51, 2: 50, 3: 0})
    audit = run_audit(ACCOUNTS, ENTRIES, LINES, at, APPLIED, [malformed])
    assert audit.degraded_accounts == []
    assert failed(by_name(audit)) == ["S2"]
