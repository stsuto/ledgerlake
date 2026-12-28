"""Each check's SQL against small fixtures: it passes on sound rows and names the broken ones."""

from __future__ import annotations

from typing import Any

import pytest

from lake.audit import source_schema
from lake.audit.gate import CHECKS, CHECKS_DIR, CheckResult, run_checks
from lake.tables import SILVER_ACCOUNTS, SILVER_ENTRIES, SILVER_LINES, arrow_table
from tests.fixtures.recording import NOW

Rows = list[dict[str, Any]]


def account(account_id: int, currency: str = "EUR") -> dict[str, Any]:
    return {
        "id": account_id,
        "code": "BANK_CASH",
        "merchant_id": None,
        "currency": currency,
        "normal_side": "DEBIT",
        "allow_negative": True,
        "balance_minor": 0,
        "held_minor": 0,
        "version": 0,
        "created_at": NOW,
    }


def entry(entry_id: str, currency: str = "EUR") -> dict[str, Any]:
    return {
        "id": entry_id,
        "entry_type": "CAPTURE",
        "business_key": f"capture:{entry_id}",
        "currency": currency,
        "reverses_entry_id": None,
        "metadata": "{}",
        "created_at": NOW,
    }


def line(line_id: int, entry_id: str, account_id: int, side: str, amount: int) -> dict[str, Any]:
    return {
        "id": line_id,
        "entry_id": entry_id,
        "line_no": line_id,
        "account_id": account_id,
        "side": side,
        "amount_minor": amount,
    }


ACCOUNTS = [account(1), account(2), account(3, "USD")]
ENTRIES = [entry("a"), entry("b")]
LINES = [
    line(1, "a", 1, "DEBIT", 100),
    line(2, "a", 2, "CREDIT", 97),
    line(3, "a", 2, "CREDIT", 3),
    line(4, "b", 2, "DEBIT", 50),
    line(5, "b", 1, "CREDIT", 50),
]


def check(accounts: Rows, entries: Rows, lines: Rows) -> dict[str, CheckResult]:
    results = run_checks(
        {
            "accounts": arrow_table(SILVER_ACCOUNTS, accounts),
            "journal_entries": arrow_table(SILVER_ENTRIES, entries),
            "journal_lines": arrow_table(SILVER_LINES, lines),
        }
    )
    return {result.check: result for result in results}


def test_every_check_has_a_file_and_every_file_is_a_check() -> None:
    # A SQL file that nobody runs would look like a check and guard nothing.
    # The gate runs CHECKS; the checkpoint runs C5, in Postgres.
    files = sorted(path.stem for path in CHECKS_DIR.glob("*.sql"))
    assert files == sorted([*CHECKS, source_schema.CHECK])


@pytest.mark.parametrize("empty", [False, True])
def test_sound_rows_pass_every_check(empty: bool) -> None:
    results = check([], [], []) if empty else check(ACCOUNTS, ENTRIES, LINES)
    assert list(results) == ["I1", "I8"]
    assert all(result.passed for result in results.values())


def test_i1_names_an_unbalanced_entry_and_only_that_one() -> None:
    lines = [*LINES[:2], line(3, "a", 2, "CREDIT", 4), *LINES[3:]]
    result = check(ACCOUNTS, ENTRIES, lines)["I1"]
    assert result.offending == [
        {"entry_id": "a", "debits": 100, "credits": 101, "lines_in_another_currency": 0}
    ]


def test_i1_fails_a_balanced_entry_with_a_line_in_another_currency() -> None:
    lines = [*LINES[:4], line(5, "b", 3, "CREDIT", 50)]
    result = check(ACCOUNTS, ENTRIES, lines)["I1"]
    assert [(row["entry_id"], row["lines_in_another_currency"]) for row in result.offending] == [("b", 1)]


@pytest.mark.parametrize(
    ("accounts", "entries"),
    [(ACCOUNTS[1:], ENTRIES), (ACCOUNTS, ENTRIES[:1]), ([], [])],
    ids=["account missing", "entry missing", "both missing"],
)
def test_i1_fails_a_balanced_entry_whose_account_or_header_is_missing(accounts: Rows, entries: Rows) -> None:
    assert not check(accounts, entries, LINES)["I1"].passed


def test_i1_adds_amounts_that_do_not_fit_in_64_bits() -> None:
    big = 2**63 - 1
    lines = [
        line(1, "a", 1, "DEBIT", big),
        line(2, "a", 1, "DEBIT", big),
        line(3, "a", 2, "CREDIT", big),
        line(4, "a", 2, "CREDIT", big - 1),
    ]
    result = check(ACCOUNTS, ENTRIES, lines)["I1"]
    assert [(row["debits"], row["credits"]) for row in result.offending] == [(2 * big, 2 * big - 1)]


def test_i8_fails_an_entry_applied_twice_which_i1_cannot_see() -> None:
    results = check(ACCOUNTS, [*ENTRIES, ENTRIES[1]], [*LINES, *LINES[3:]])
    assert results["I8"].offending == [
        {"silver_table": "journal_entries", "id": "b", "copies": 2},
        {"silver_table": "journal_lines", "id": "4", "copies": 2},
        {"silver_table": "journal_lines", "id": "5", "copies": 2},
    ]


def test_i8_fails_an_account_that_is_there_twice() -> None:
    result = check([*ACCOUNTS, account(3, "USD")], ENTRIES, LINES)["I8"]
    assert result.offending == [{"silver_table": "accounts", "id": "3", "copies": 2}]
