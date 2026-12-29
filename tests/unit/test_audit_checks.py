"""Each check's SQL against small fixtures: it passes on sound rows and names the broken ones."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from typing import Any

import pytest

from lake.applier.assembly import ChangeEvent, SourceTransaction, assemble
from lake.applier.checkpoint import Checkpoint, Totals
from lake.applier.silver_rows import silver_rows
from lake.audit import source_schema
from lake.audit.gate import CHANGE_CHECK, CHECKS, CHECKS_DIR, Audit, CheckResult, run_checks
from lake.tables import SILVER_ACCOUNTS, SILVER_ENTRIES, SILVER_LINES, arrow_table
from tests.fixtures.recording import NOW, bronze_rows

Row = dict[str, Any]
Rows = list[Row]

MERCHANT_ID = "22222222-2222-4222-8222-222222222222"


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


def merchant(account_id: int, *, balance: int = 0, held: int = 0) -> Row:
    return account(account_id, balance=balance, normal_side="CREDIT") | {
        "code": "MERCHANT_PAYABLE",
        "merchant_id": MERCHANT_ID,
        "allow_negative": False,
        "held_minor": held,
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


def change(table: str, before: Row | None, after: Row | None) -> ChangeEvent:
    """One change of a row, with the row images as change capture sends them."""
    op = "c" if before is None else "d" if after is None else "u"
    # `transaction` sets the id and the LSN.
    return ChangeEvent(table, op, lsn=0, source_tx_id=0, key=None, before=image(before), after=image(after))


def image(row: Row | None) -> Row | None:
    if row is None or "created_at" not in row:
        return row
    return row | {"created_at": row["created_at"].isoformat()}


def inserts(table: str, rows: Rows) -> list[ChangeEvent]:
    return [change(table, None, row) for row in rows]


def transaction(source_tx_id: int, *events: ChangeEvent) -> SourceTransaction:
    end_lsn = source_tx_id * 100
    placed = [
        replace(event, source_tx_id=source_tx_id, lsn=end_lsn - len(events) + n)
        for n, event in enumerate(events)
    ]
    return SourceTransaction(source_tx_id, end_lsn, tuple(placed))


def counter(row: Row, before: int, after: int) -> ChangeEvent:
    """An update of an account's balance_minor."""
    return change("accounts", row | {"balance_minor": before}, row | {"balance_minor": after})


# The source transactions that wrote the rows above. The accounts are opened in the first one, which
# also uses them.
OPEN_ACCOUNTS = inserts("accounts", [row | {"balance_minor": 0} for row in ACCOUNTS])
ENTRY_A = [*inserts("journal_entries", ENTRIES[:1]), *inserts("journal_lines", LINES[:3])]
ENTRY_B = [*inserts("journal_entries", ENTRIES[1:]), *inserts("journal_lines", LINES[3:])]
APPLIED = [
    transaction(10, *OPEN_ACCOUNTS, *ENTRY_A, counter(ACCOUNTS[0], 0, 100), counter(ACCOUNTS[1], 0, 100)),
    transaction(11, *ENTRY_B, counter(ACCOUNTS[0], 100, 50), counter(ACCOUNTS[1], 100, 50)),
]


def run_audit(
    accounts: Rows,
    entries: Rows,
    lines: Rows,
    at: Checkpoint = CHECKPOINT,
    applied: Sequence[SourceTransaction] = (),
    quarantined: Sequence[SourceTransaction] = (),
) -> Audit:
    return run_checks(
        {
            "accounts": arrow_table(SILVER_ACCOUNTS, accounts),
            "journal_entries": arrow_table(SILVER_ENTRIES, entries),
            "journal_lines": arrow_table(SILVER_LINES, lines),
        },
        at,
        applied,
        [event for rejected in quarantined for event in rejected.events],
    )


def check(
    accounts: Rows,
    entries: Rows,
    lines: Rows,
    at: Checkpoint = CHECKPOINT,
    applied: Sequence[SourceTransaction] = (),
) -> dict[str, CheckResult]:
    return by_name(run_audit(accounts, entries, lines, at, applied))


def by_name(audit: Audit) -> dict[str, CheckResult]:
    return {result.check: result for result in audit.checks}


def failed(results: dict[str, CheckResult]) -> list[str]:
    return [name for name, result in results.items() if not result.passed]


def test_every_check_has_a_file_and_every_file_is_a_check() -> None:
    # A SQL file that nobody runs would look like a check and guard nothing.
    # The gate runs CHECKS and CHANGE_CHECK; the checkpoint runs C5, in Postgres.
    files = sorted(path.stem for path in CHECKS_DIR.glob("*.sql"))
    assert files == sorted([*CHECKS, CHANGE_CHECK, source_schema.CHECK])


@pytest.mark.parametrize("empty", [False, True])
def test_sound_rows_pass_every_check(empty: bool) -> None:
    results = (
        check([], [], [], checkpoint(0, {}, {}))
        if empty
        else check(ACCOUNTS, ENTRIES, LINES, applied=APPLIED)
    )
    assert list(results) == ["I1", "I2", "I3", "I4", "I5", "I6", "I7", "I8", "S1", "S2"]
    assert all(result.passed for result in results.values())


def test_the_whole_recording_passes_every_check() -> None:
    transactions = assemble(bronze_rows(), cursor=0)
    rows = silver_rows(transactions)
    currencies = {row["id"]: row["currency"] for row in rows.entries}

    def side_total(currency: str, side: str) -> int:
        return sum(
            row["amount_minor"]
            for row in rows.lines
            if currencies[row["entry_id"]] == currency and row["side"] == side
        )

    at = checkpoint(
        len(rows.lines),
        {name: Totals(side_total(name, "DEBIT"), side_total(name, "CREDIT")) for name in currencies.values()},
        {row["id"]: row["balance_minor"] for row in rows.accounts},
    )
    results = check(rows.accounts, rows.entries, rows.lines, at, transactions)
    assert {name: result.offending for name, result in results.items()} == {name: [] for name in CHECKS}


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


def test_i2_names_an_entry_with_one_line_and_one_with_none() -> None:
    entries = [*ENTRIES, entry("one"), entry("none")]
    result = check(ACCOUNTS, entries, [*LINES, line(6, "one", 1, "DEBIT", 5)])["I2"]
    # Entry b has exactly two lines and is not here.
    assert result.offending == [{"entry_id": "none", "lines": 0}, {"entry_id": "one", "lines": 1}]


def test_i2_does_not_count_one_line_twice() -> None:
    # The entry's row is there twice, so a join gives two rows for its only line.
    result = check(ACCOUNTS, [ENTRIES[0], ENTRIES[1], ENTRIES[1]], LINES[:4])["I2"]
    assert result.offending == [{"entry_id": "b", "lines": 1}]


def test_i3_names_a_business_key_that_two_entries_share() -> None:
    entries = [*ENTRIES, entry("d") | {"business_key": "capture:a"}, entry("c")]
    result = check(ACCOUNTS, entries, LINES)["I3"]
    assert result.offending == [{"business_key": "capture:a", "copies": 2, "entry_ids": ["a", "d"]}]


def test_i4_names_an_entry_that_is_reversed_twice() -> None:
    def reversal(entry_id: str, of: str) -> Row:
        return entry(entry_id) | {"entry_type": "REVERSAL", "reverses_entry_id": of}

    # b is reversed once. a and b themselves reverse nothing, and that is not one shared target.
    entries = [*ENTRIES, reversal("c", of="b"), reversal("e", of="a"), reversal("d", of="a")]
    result = check(ACCOUNTS, entries, LINES)["I4"]
    assert result.offending == [{"reversed_entry_id": "a", "reversals": 2, "reversing_entry_ids": ["d", "e"]}]


@pytest.mark.parametrize(
    ("held", "taken", "offending"),
    [
        (0, 100, []),  # exactly zero is available
        (0, 101, [{"account_id": 2, "from_lines": -1, "held_minor": 0, "available": -1}]),
        (30, 70, []),
        (30, 71, [{"account_id": 2, "from_lines": 29, "held_minor": 30, "available": -1}]),
    ],
)
def test_i5_names_a_merchant_account_that_is_overdrawn(held: int, taken: int, offending: Rows) -> None:
    # The cached balance says that all is well. Only the lines count.
    accounts = [ACCOUNTS[0], merchant(2, balance=1000, held=held)]
    lines = [
        line(1, "a", 1, "DEBIT", 100),
        line(2, "a", 2, "CREDIT", 100),
        line(3, "b", 2, "DEBIT", taken),
        line(4, "b", 1, "CREDIT", taken),
    ]
    assert check(accounts, ENTRIES, lines)["I5"].offending == offending


def test_i5_fails_a_hold_on_an_account_without_lines() -> None:
    result = check([*ACCOUNTS, merchant(4, held=1)], ENTRIES, LINES)["I5"]
    assert result.offending == [{"account_id": 4, "from_lines": 0, "held_minor": 1, "available": -1}]


def test_i5_lets_a_platform_account_go_below_zero() -> None:
    lines = [line(1, "a", 1, "CREDIT", 100), line(2, "a", 2, "DEBIT", 100)]
    assert check(ACCOUNTS, ENTRIES, lines)["I5"].passed


def test_i5_adds_amounts_that_do_not_fit_in_64_bits() -> None:
    big = 2**63 - 1
    lines = [line(n, "a", 2, "DEBIT", big) for n in (1, 2)]
    assert check([ACCOUNTS[0], merchant(2, held=1)], ENTRIES, lines)["I5"].offending == [
        {"account_id": 2, "from_lines": -2 * big, "held_minor": 1, "available": -2 * big - 1}
    ]


def test_i6_names_the_currency_that_does_not_balance() -> None:
    accounts = [*ACCOUNTS, account(4, "USD")]
    entries = [*ENTRIES, entry("c", "USD")]
    lines = [*LINES, line(6, "c", 3, "DEBIT", 10), line(7, "c", 4, "CREDIT", 9)]
    assert check(accounts, entries, lines)["I6"].offending == [
        {"currency": "USD", "debits": 10, "credits": 9}
    ]


def test_i6_does_not_let_two_currencies_make_up_for_each_other() -> None:
    entries = [entry("a"), entry("b", "USD")]
    lines = [
        line(1, "a", 1, "DEBIT", 10),
        line(2, "a", 2, "CREDIT", 9),
        line(3, "b", 3, "DEBIT", 9),
        line(4, "b", 3, "CREDIT", 10),
    ]
    assert check(ACCOUNTS, entries, lines)["I6"].offending == [
        {"currency": "EUR", "debits": 10, "credits": 9},
        {"currency": "USD", "debits": 9, "credits": 10},
    ]


def test_i6_fails_lines_whose_entry_is_missing_although_they_balance() -> None:
    assert check(ACCOUNTS, ENTRIES[:1], LINES)["I6"].offending == [
        {"currency": None, "debits": 50, "credits": 50}
    ]


def test_i6_adds_amounts_that_do_not_fit_in_64_bits() -> None:
    big = 2**63 - 1
    lines = [line(n, "a", 1, "DEBIT", big) for n in (1, 2)] + [
        line(3, "a", 2, "CREDIT", big),
        line(4, "a", 2, "CREDIT", big - 1),
    ]
    assert check(ACCOUNTS, ENTRIES, lines)["I6"].offending == [
        {"currency": "EUR", "debits": 2 * big, "credits": 2 * big - 1}
    ]


def i7_row(source_tx_id: int, account_id: int, balance_change: int, from_lines: int) -> Row:
    return {
        "source_tx_id": source_tx_id,
        "account_id": account_id,
        "balance_change": balance_change,
        "from_lines": from_lines,
    }


def i7(*applied: SourceTransaction, accounts: Rows = ACCOUNTS) -> Rows:
    return check(accounts, ENTRIES, LINES, applied=applied)["I7"].offending


def test_i7_finds_two_transactions_whose_errors_cancel_out() -> None:
    # Account 1 is one unit too high after the first and right again after the second.
    first = transaction(10, *ENTRY_A, counter(ACCOUNTS[0], 0, 101), counter(ACCOUNTS[1], 0, 100))
    second = transaction(11, *ENTRY_B, counter(ACCOUNTS[0], 101, 50), counter(ACCOUNTS[1], 100, 50))
    results = check(ACCOUNTS, ENTRIES, LINES, applied=[first, second])
    assert results["I7"].offending == [i7_row(10, 1, 101, 100), i7_row(11, 1, -51, -50)]
    assert failed(results) == ["I7"]


def test_i7_fails_lines_without_an_account_update() -> None:
    assert i7(transaction(11, *ENTRY_B)) == [i7_row(11, 1, 0, -50), i7_row(11, 2, 0, -50)]


def test_i7_fails_an_account_update_without_lines() -> None:
    assert i7(transaction(11, counter(ACCOUNTS[0], 50, 57))) == [i7_row(11, 1, 7, 0)]


def test_i7_passes_an_update_without_lines_that_leaves_the_balance_alone() -> None:
    # Placing a hold changes held_minor and version only.
    hold = change("accounts", ACCOUNTS[0], ACCOUNTS[0] | {"held_minor": 5, "version": 1})
    # Two updates that cancel out are a change of zero too.
    there_and_back = [counter(ACCOUNTS[1], 50, 60), counter(ACCOUNTS[1], 60, 50)]
    assert i7(transaction(11, hold, *there_and_back)) == []


def test_i7_adds_up_two_updates_of_one_account() -> None:
    update_2 = counter(ACCOUNTS[1], 100, 50)
    steps = [counter(ACCOUNTS[0], 100, 70), counter(ACCOUNTS[0], 70, 50)]
    assert i7(transaction(11, *ENTRY_B, *steps, update_2)) == []
    # The second step is missing. Each image alone looks plausible.
    assert i7(transaction(11, *ENTRY_B, steps[0], update_2)) == [i7_row(11, 1, -30, -50)]


def test_i7_counts_a_new_account_from_zero() -> None:
    opened_with_money = change("accounts", None, account(4, balance=5))
    assert i7(transaction(12, opened_with_money), accounts=[*ACCOUNTS, account(4, balance=5)]) == [
        i7_row(12, 4, 5, 0)
    ]


def test_i7_does_not_look_at_history() -> None:
    # The balance before is wrong by 900, and that is not this transaction's doing.
    assert i7(transaction(11, *ENTRY_B, counter(ACCOUNTS[0], 1000, 950), counter(ACCOUNTS[1], 100, 50))) == []


def test_i7_fails_a_line_on_an_account_that_silver_does_not_have() -> None:
    lines = inserts("journal_lines", [line(6, "c", 9, "DEBIT", 5), line(7, "c", 9, "CREDIT", 5)])
    # Without the account there is no normal side, so no sign that could be trusted.
    offending = i7(transaction(12, *lines))
    assert [(row["source_tx_id"], row["account_id"]) for row in offending] == [(12, 9)]


def test_i7_adds_amounts_that_do_not_fit_in_64_bits() -> None:
    big = 2**63 - 1
    lines = [line(6, "c", 1, "DEBIT", big), line(7, "c", 1, "DEBIT", big)]
    assert i7(transaction(12, *inserts("journal_lines", lines))) == [i7_row(12, 1, 0, 2 * big)]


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


def total(name: str, silver: int | None, at_checkpoint: int | None, quarantined: int = 0) -> dict[str, Any]:
    return {"total": name, "silver": silver, "checkpoint": at_checkpoint, "quarantined": quarantined}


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
    assert failed(results) == ["S2"]


def test_s2_adds_amounts_that_do_not_fit_in_64_bits() -> None:
    big = 2**63 - 1
    # The sum passes 2^63 on the way and comes back to a balance that fits.
    lines = [line(1, "a", 1, "DEBIT", big), line(2, "a", 1, "DEBIT", big), line(3, "a", 1, "CREDIT", big)]
    at = checkpoint(3, {}, {1: big})
    assert check([account(1, balance=big)], ENTRIES, lines, at)["S2"].passed
    assert check([account(1, balance=big)], ENTRIES, lines[:2], at)["S2"].offending == [
        balance(1, 2 * big, big, big)
    ]


def test_an_entry_that_is_unbalanced_in_the_source_too_fails_i1_and_i6_only() -> None:
    """Scenario 3 of the spec. The counters match the lines, so I7 passes. S1 and S2 judge the
    pipeline and not the data: silver holds what the source holds."""
    lines = [*LINES[:2], line(3, "a", 2, "CREDIT", 4), *LINES[3:]]
    accounts = [ACCOUNTS[0], account(2, balance=51, normal_side="CREDIT"), ACCOUNTS[2]]
    unbalanced = transaction(
        10,
        *OPEN_ACCOUNTS,
        *inserts("journal_entries", ENTRIES[:1]),
        *inserts("journal_lines", lines[:3]),
        counter(ACCOUNTS[0], 0, 100),
        counter(ACCOUNTS[1], 0, 101),
    )
    sound = transaction(11, *ENTRY_B, counter(ACCOUNTS[0], 100, 50), counter(ACCOUNTS[1], 101, 51))
    at = checkpoint(5, {"EUR": Totals(150, 151)}, {1: 50, 2: 51, 3: 0})
    results = check(accounts, ENTRIES, lines, at, [unbalanced, sound])
    assert failed(results) == ["I1", "I6"]
    assert results["I6"].offending == [{"currency": "EUR", "debits": 150, "credits": 151}]


def test_a_balanced_entry_without_its_counter_updates_fails_i7_and_s2_only() -> None:
    accounts = [ACCOUNTS[0] | {"balance_minor": 100}, ACCOUNTS[1] | {"balance_minor": 100}, ACCOUNTS[2]]
    at = checkpoint(5, CHECKPOINT.totals, {1: 100, 2: 100, 3: 0})
    results = check(accounts, ENTRIES, LINES, at, [APPLIED[0], transaction(11, *ENTRY_B)])
    assert failed(results) == ["I7", "S2"]
    assert results["I7"].offending == [i7_row(11, 1, 0, -50), i7_row(11, 2, 0, -50)]
