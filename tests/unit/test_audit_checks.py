"""Each check's SQL against small fixtures: it passes on sound rows and names the broken ones."""

from __future__ import annotations

from typing import Any

import pytest

from lake.applier.checkpoint import Checkpoint, Totals
from lake.audit import source_schema
from lake.audit.gate import CHANGE_CHECK, CHECKS, CHECKS_DIR, CheckResult, run_checks
from lake.tables import SILVER_ACCOUNTS, SILVER_ENTRIES, SILVER_LINES, arrow_table
from tests.fixtures.recording import NOW

Rows = list[dict[str, Any]]


def account(
    account_id: int, currency: str = "EUR", *, balance: int = 0, normal_side: str = "DEBIT"
) -> dict[str, Any]:
    return {
        "id": account_id,
        "code": "BANK_CASH",
        "merchant_id": None,
        "currency": currency,
        "normal_side": normal_side,
        "allow_negative": True,
        "balance_minor": balance,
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


ACCOUNTS = [account(1, balance=50), account(2, balance=50, normal_side="CREDIT"), account(3, "USD")]
ENTRIES = [entry("a"), entry("b")]
LINES = [
    line(1, "a", 1, "DEBIT", 100),
    line(2, "a", 2, "CREDIT", 97),
    line(3, "a", 2, "CREDIT", 3),
    line(4, "b", 2, "DEBIT", 50),
    line(5, "b", 1, "CREDIT", 50),
]


def checkpoint(line_count: int, totals: dict[str, Totals], balances: dict[int, int]) -> Checkpoint:
    return Checkpoint("id", 1, line_count, totals, balances)


# What Postgres would say of the rows above.
CHECKPOINT = checkpoint(5, {"EUR": Totals(150, 150)}, {1: 50, 2: 50, 3: 0})


def check(accounts: Rows, entries: Rows, lines: Rows, at: Checkpoint = CHECKPOINT) -> dict[str, CheckResult]:
    results = run_checks(
        {
            "accounts": arrow_table(SILVER_ACCOUNTS, accounts),
            "journal_entries": arrow_table(SILVER_ENTRIES, entries),
            "journal_lines": arrow_table(SILVER_LINES, lines),
        },
        at,
    ).checks
    return {result.check: result for result in results}


def test_every_check_has_a_file_and_every_file_is_a_check() -> None:
    # A SQL file that nobody runs would look like a check and guard nothing.
    # The gate runs CHECKS and CHANGE_CHECK; the checkpoint runs C5, in Postgres.
    files = sorted(path.stem for path in CHECKS_DIR.glob("*.sql"))
    assert files == sorted([*CHECKS, CHANGE_CHECK, source_schema.CHECK])


@pytest.mark.parametrize("empty", [False, True])
def test_sound_rows_pass_every_check(empty: bool) -> None:
    results = check([], [], [], checkpoint(0, {}, {})) if empty else check(ACCOUNTS, ENTRIES, LINES)
    assert list(results) == ["I1", "I8", "S1", "S2"]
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


def total(name: str, silver: int | None, at_checkpoint: int | None) -> dict[str, Any]:
    return {"total": name, "silver": silver, "checkpoint": at_checkpoint}


@pytest.mark.parametrize(
    ("lines", "offending"),
    [
        # A whole entry is missing: what is left is balanced, and only the source knows better.
        (LINES[:3], [total("EUR credits", 100, 150), total("EUR debits", 100, 150), total("lines", 3, 5)]),
        # An entry too many.
        (
            [*LINES, line(6, "b", 1, "DEBIT", 7), line(7, "b", 1, "CREDIT", 7)],
            [total("EUR credits", 157, 150), total("EUR debits", 157, 150), total("lines", 7, 5)],
        ),
        # The right number of lines, and one wrong amount.
        ([*LINES[:4], line(5, "b", 1, "CREDIT", 51)], [total("EUR credits", 151, 150)]),
        # One line became two: only the count shows it.
        ([*LINES[:4], line(5, "b", 1, "CREDIT", 20), line(6, "b", 1, "CREDIT", 30)], [total("lines", 6, 5)]),
    ],
    ids=["missing entry", "extra entry", "wrong amount", "split line"],
)
def test_s1_names_each_total_that_differs(lines: Rows, offending: Rows) -> None:
    assert check(ACCOUNTS, ENTRIES, lines)["S1"].offending == offending


def test_s1_fails_a_currency_that_only_one_side_has() -> None:
    with_usd = checkpoint(5, {"EUR": Totals(150, 150), "USD": Totals(9, 9)}, CHECKPOINT.balances)
    assert check(ACCOUNTS, ENTRIES, LINES, with_usd)["S1"].offending == [
        total("USD credits", None, 9),
        total("USD debits", None, 9),
    ]
    without_eur = checkpoint(5, {}, CHECKPOINT.balances)
    assert check(ACCOUNTS, ENTRIES, LINES, without_eur)["S1"].offending == [
        total("EUR credits", 150, None),
        total("EUR debits", 150, None),
    ]


def test_s1_compares_totals_that_do_not_fit_in_64_bits_to_the_last_unit() -> None:
    big = 2**63 - 1
    lines = [line(n, "a", 1, "DEBIT", big) for n in (1, 2)] + [line(n, "a", 2, "CREDIT", big) for n in (3, 4)]
    exact = checkpoint(4, {"EUR": Totals(2 * big, 2 * big)}, {})
    one_less = checkpoint(4, {"EUR": Totals(2 * big, 2 * big - 1)}, {})
    assert check(ACCOUNTS, ENTRIES, lines, exact)["S1"].passed
    assert check(ACCOUNTS, ENTRIES, lines, one_less)["S1"].offending == [
        total("EUR credits", 2 * big, 2 * big - 1)
    ]


def balance(account_id: int, lines: int | None, cached: int | None, at: int | None) -> dict[str, Any]:
    return {"account_id": account_id, "from_lines": lines, "cached": cached, "checkpoint": at}


@pytest.mark.parametrize(
    ("accounts", "lines", "offending"),
    [
        # The account images arrived and the lines of entry b did not.
        (ACCOUNTS, LINES[:3], [balance(1, 100, 50, 50), balance(2, 100, 50, 50)]),
        # The lines arrived and the newest image of account 2 did not.
        (
            [ACCOUNTS[0], account(2, balance=100, normal_side="CREDIT"), ACCOUNTS[2]],
            LINES,
            [balance(2, 50, 100, 50)],
        ),
        # The account never arrived. It has no lines, so nothing else would notice.
        (ACCOUNTS[:2], LINES, [balance(3, None, None, 0)]),
        # Postgres does not have the account.
        ([*ACCOUNTS, account(4)], LINES, [balance(4, 0, 0, None)]),
    ],
    ids=["missing lines", "old account image", "missing account", "extra account"],
)
def test_s2_names_each_account_that_differs(accounts: Rows, lines: Rows, offending: Rows) -> None:
    assert check(accounts, ENTRIES, lines)["S2"].offending == offending


def test_s2_fails_when_silver_agrees_with_itself_and_not_with_the_source() -> None:
    at = checkpoint(5, CHECKPOINT.totals, {1: 51, 2: 50, 3: 0})
    results = check(ACCOUNTS, ENTRIES, LINES, at)
    assert results["S2"].offending == [balance(1, 50, 50, 51)]
    assert [name for name, result in results.items() if not result.passed] == ["S2"]


def test_s2_adds_amounts_that_do_not_fit_in_64_bits() -> None:
    big = 2**63 - 1
    # The sum passes 2^63 on the way and comes back to a balance that fits.
    lines = [line(1, "a", 1, "DEBIT", big), line(2, "a", 1, "DEBIT", big), line(3, "a", 1, "CREDIT", big)]
    at = checkpoint(3, {}, {1: big})
    assert check([account(1, balance=big)], ENTRIES, lines, at)["S2"].passed
    assert check([account(1, balance=big)], ENTRIES, lines[:2], at)["S2"].offending == [
        balance(1, 2 * big, big, big)
    ]


def test_an_entry_that_is_unbalanced_in_the_source_too_fails_i1_and_not_s1_or_s2() -> None:
    """S1 and S2 judge the pipeline and not the data: silver holds what the source holds."""
    lines = [*LINES[:2], line(3, "a", 2, "CREDIT", 4), *LINES[3:]]
    accounts = [ACCOUNTS[0], account(2, balance=51, normal_side="CREDIT"), ACCOUNTS[2]]
    results = check(accounts, ENTRIES, lines, checkpoint(5, {"EUR": Totals(150, 151)}, {1: 50, 2: 51, 3: 0}))
    assert [name for name, result in results.items() if not result.passed] == ["I1"]
