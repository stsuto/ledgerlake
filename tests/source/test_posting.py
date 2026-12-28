"""The write protocol of the seeder against a real Postgres, one connection at a time."""

from __future__ import annotations

import uuid
from collections.abc import Iterator

import psycopg
import pytest

from source.connection import APP, SourceSettings, connect
from source.seeder import entries
from source.seeder.entries import PlatformAccounts
from source.seeder.posting import (
    Outcome,
    load_platform_accounts,
    open_merchant_account,
    post_entry,
    post_reversal,
    read_entry,
)
from tests.ledger_checks import assert_ledger_is_sound
from tests.source.sql_helpers import count


@pytest.fixture
def conn(source: SourceSettings) -> Iterator[psycopg.Connection]:
    with connect(source, APP) as connection:
        yield connection


@pytest.fixture
def eur(conn: psycopg.Connection) -> PlatformAccounts:
    return load_platform_accounts(conn)["EUR"]


def balances(conn: psycopg.Connection, *account_ids: int) -> list[tuple[int, int]]:
    """(balance_minor, version) of each account, in the order asked."""
    found = {
        row[0]: (row[1], row[2])
        for row in conn.execute(
            "SELECT id, balance_minor, version FROM accounts WHERE id = ANY(%s)", (list(account_ids),)
        )
    }
    return [found[account_id] for account_id in account_ids]


def test_platform_accounts_are_loaded_for_all_three_currencies(conn: psycopg.Connection) -> None:
    platform = load_platform_accounts(conn)
    assert sorted(platform) == ["EUR", "JPY", "USD"]
    ids = [(p.processor_receivable, p.bank_cash, p.fee_revenue) for p in platform.values()]
    assert len({account_id for triple in ids for account_id in triple}) == 9


def test_opening_a_merchant_account_twice_gives_the_same_account(conn: psycopg.Connection) -> None:
    merchant_id = uuid.uuid4()
    first = open_merchant_account(conn, merchant_id, "EUR")
    assert open_merchant_account(conn, merchant_id, "EUR") == first
    assert open_merchant_account(conn, merchant_id, "USD") != first
    row = conn.execute(
        "SELECT code, currency, normal_side, allow_negative, balance_minor FROM accounts WHERE id = %s",
        (first,),
    ).fetchone()
    assert row == ("MERCHANT_PAYABLE", "EUR", "CREDIT", False, 0)


def test_a_capture_writes_the_entry_its_lines_and_the_counters(
    conn: psycopg.Connection, eur: PlatformAccounts
) -> None:
    merchant = open_merchant_account(conn, uuid.uuid4(), "EUR")
    entry = entries.capture(uuid.uuid4(), eur, merchant, 10_000)

    assert post_entry(conn, entry) is Outcome.POSTED

    assert read_entry(conn, entry.id) == entry
    assert balances(conn, eur.processor_receivable, merchant, eur.fee_revenue) == [
        (10_000, 1),
        (9_710, 1),
        (290, 1),
    ]
    assert_ledger_is_sound(conn)


def test_all_four_entry_types_move_the_balances_as_the_spec_says(
    conn: psycopg.Connection, eur: PlatformAccounts
) -> None:
    merchant = open_merchant_account(conn, uuid.uuid4(), "EUR")
    capture = entries.capture(uuid.uuid4(), eur, merchant, 10_000)
    assert post_entry(conn, capture) is Outcome.POSTED
    assert post_entry(conn, entries.settlement(uuid.uuid4(), eur, 10_000)) is Outcome.POSTED
    payout = entries.payout(uuid.uuid4(), eur, merchant, 4_000)
    assert post_entry(conn, payout) is Outcome.POSTED
    assert post_reversal(conn, uuid.uuid4(), payout.id) is Outcome.POSTED

    # Receivable: +10,000 capture, -10,000 settlement. Cash: +10,000, -4,000, +4,000.
    # Merchant: +9,710, -4,000, +4,000. Fee revenue: +290.
    assert balances(conn, eur.processor_receivable, eur.bank_cash, merchant, eur.fee_revenue) == [
        (0, 2),
        (10_000, 3),
        (9_710, 3),
        (290, 1),
    ]
    types = conn.execute("SELECT entry_type, count(*) FROM journal_entries GROUP BY 1 ORDER BY 1").fetchall()
    assert types == [("CAPTURE", 1), ("PAYOUT", 1), ("REVERSAL", 1), ("SETTLEMENT", 1)]
    assert_ledger_is_sound(conn)


def test_the_same_business_event_is_written_once(conn: psycopg.Connection, eur: PlatformAccounts) -> None:
    entry = entries.settlement(uuid.uuid4(), eur, 500)
    assert post_entry(conn, entry) is Outcome.POSTED
    assert post_entry(conn, entry) is Outcome.DUPLICATE

    assert (count(conn, "journal_entries"), count(conn, "journal_lines")) == (1, 2)
    assert balances(conn, eur.bank_cash, eur.processor_receivable) == [(500, 1), (-500, 1)]


def test_a_payout_larger_than_the_balance_is_skipped(conn: psycopg.Connection, eur: PlatformAccounts) -> None:
    merchant = open_merchant_account(conn, uuid.uuid4(), "EUR")
    assert post_entry(conn, entries.capture(uuid.uuid4(), eur, merchant, 10_000)) is Outcome.POSTED

    assert post_entry(conn, entries.payout(uuid.uuid4(), eur, merchant, 9_711)) is Outcome.INSUFFICIENT_FUNDS
    assert count(conn, "journal_entries") == 1
    assert balances(conn, merchant) == [(9_710, 1)]

    # Exactly the balance is allowed: the account ends at zero.
    assert post_entry(conn, entries.payout(uuid.uuid4(), eur, merchant, 9_710)) is Outcome.POSTED
    assert balances(conn, merchant) == [(0, 2)]
    assert_ledger_is_sound(conn)


def test_a_reversal_restores_the_balances_and_happens_once(
    conn: psycopg.Connection, eur: PlatformAccounts
) -> None:
    merchant = open_merchant_account(conn, uuid.uuid4(), "EUR")
    capture = entries.capture(uuid.uuid4(), eur, merchant, 10_000)
    assert post_entry(conn, capture) is Outcome.POSTED

    reversal_id = uuid.uuid4()
    assert post_reversal(conn, reversal_id, capture.id) is Outcome.POSTED
    # A second reversal is skipped too. The balance check (step 2) comes before the key check
    # (step 3), and the merchant is back at zero, so this one stops at step 2.
    assert post_reversal(conn, uuid.uuid4(), capture.id) is Outcome.INSUFFICIENT_FUNDS

    assert balances(conn, eur.processor_receivable, merchant, eur.fee_revenue) == [(0, 2), (0, 2), (0, 2)]
    written = read_entry(conn, reversal_id)
    assert written is not None
    assert (written.entry_type, written.business_key, written.reverses_entry_id) == (
        "REVERSAL",
        f"reversal:{capture.id}",
        capture.id,
    )
    assert count(conn, "journal_entries") == 2
    assert_ledger_is_sound(conn)


def test_a_second_reversal_of_the_same_entry_stops_at_the_business_key(
    conn: psycopg.Connection, eur: PlatformAccounts
) -> None:
    # A settlement touches only platform accounts, so nothing but the key can stop the second.
    settlement = entries.settlement(uuid.uuid4(), eur, 500)
    assert post_entry(conn, settlement) is Outcome.POSTED
    assert post_reversal(conn, uuid.uuid4(), settlement.id) is Outcome.POSTED
    assert post_reversal(conn, uuid.uuid4(), settlement.id) is Outcome.DUPLICATE
    assert count(conn, "journal_entries") == 2
    assert balances(conn, eur.bank_cash, eur.processor_receivable) == [(0, 2), (0, 2)]


def test_a_reversal_that_would_overdraw_the_merchant_is_skipped(
    conn: psycopg.Connection, eur: PlatformAccounts
) -> None:
    merchant = open_merchant_account(conn, uuid.uuid4(), "EUR")
    capture = entries.capture(uuid.uuid4(), eur, merchant, 10_000)
    assert post_entry(conn, capture) is Outcome.POSTED
    assert post_entry(conn, entries.payout(uuid.uuid4(), eur, merchant, 9_000)) is Outcome.POSTED

    assert post_reversal(conn, uuid.uuid4(), capture.id) is Outcome.INSUFFICIENT_FUNDS
    assert count(conn, "journal_entries") == 2
    assert_ledger_is_sound(conn)


def test_a_reversal_of_an_entry_that_is_not_in_the_journal_is_skipped(conn: psycopg.Connection) -> None:
    assert post_reversal(conn, uuid.uuid4(), uuid.uuid4()) is Outcome.TARGET_MISSING
    assert count(conn, "journal_entries") == 0


def test_the_seeder_refuses_to_reverse_a_reversal(conn: psycopg.Connection, eur: PlatformAccounts) -> None:
    settlement = entries.settlement(uuid.uuid4(), eur, 500)
    assert post_entry(conn, settlement) is Outcome.POSTED
    reversal_id = uuid.uuid4()
    assert post_reversal(conn, reversal_id, settlement.id) is Outcome.POSTED
    with pytest.raises(ValueError, match="is itself a reversal"):
        post_reversal(conn, uuid.uuid4(), reversal_id)
    assert count(conn, "journal_entries") == 2


def test_an_entry_on_an_account_that_does_not_exist_is_an_error(
    conn: psycopg.Connection, eur: PlatformAccounts
) -> None:
    with pytest.raises(ValueError, match="names an account that does not exist"):
        post_entry(conn, entries.payout(uuid.uuid4(), eur, 999_999, 100))
    assert count(conn, "journal_entries") == 0


def test_an_unbalanced_entry_from_the_seeder_is_rejected_by_the_database(
    conn: psycopg.Connection, eur: PlatformAccounts
) -> None:
    # The seeder's own builders cannot produce this. If a bug ever did, the commit fails.
    balanced = entries.settlement(uuid.uuid4(), eur, 500)
    broken = entries.Entry(
        balanced.id,
        balanced.entry_type,
        balanced.business_key,
        balanced.currency,
        (balanced.lines[0], entries.Line(eur.processor_receivable, "CREDIT", 499)),
    )
    with pytest.raises(psycopg.errors.CheckViolation, match="is not balanced"):
        post_entry(conn, broken)
    assert count(conn, "journal_entries") == 0
    assert balances(conn, eur.bank_cash) == [(0, 0)]
