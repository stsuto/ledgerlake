"""Two connections on the same accounts, with the interleaving fixed by the test.

Each test holds one writer in the middle of its transaction, starts a second writer in a
thread, waits until Postgres reports that the second is blocked on a lock, and only then
lets the first continue. The outcome therefore does not depend on timing.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor

import psycopg
import pytest

from source.connection import APP, SourceSettings, connect
from source.seeder import entries, faults
from source.seeder.entries import Entry, Line, PlatformAccounts
from source.seeder.posting import (
    Outcome,
    load_platform_accounts,
    open_merchant_account,
    post_entry,
    post_reversal,
    write_entry,
)
from tests.ledger_checks import assert_ledger_is_sound
from tests.source.concurrency import wait_until_blocked
from tests.source.sql_helpers import count
from tests.support import SUPERUSER


@pytest.fixture
def first(source: SourceSettings) -> Iterator[psycopg.Connection]:
    with connect(source, APP) as conn:
        yield conn


@pytest.fixture
def second(source: SourceSettings) -> Iterator[psycopg.Connection]:
    with connect(source, APP) as conn:
        yield conn


@pytest.fixture
def observer(source: SourceSettings) -> Iterator[psycopg.Connection]:
    with connect(source, SUPERUSER, autocommit=True) as conn:
        yield conn


@pytest.fixture
def eur(first: psycopg.Connection) -> PlatformAccounts:
    return load_platform_accounts(first)["EUR"]


def test_two_payouts_of_the_whole_balance_pay_out_once(
    first: psycopg.Connection, second: psycopg.Connection, observer: psycopg.Connection, eur: PlatformAccounts
) -> None:
    """Without the row lock of step 1, both payouts would read the same balance and both
    would pass the check; the second would then fail on the database's CHECK."""
    merchant = open_merchant_account(first, uuid.uuid4(), "EUR")
    assert post_entry(first, entries.capture(uuid.uuid4(), eur, merchant, 10_000)) is Outcome.POSTED

    # The first payout has done steps 1 to 5 and has not committed.
    assert write_entry(first, entries.payout(uuid.uuid4(), eur, merchant, 9_710)) is Outcome.POSTED
    with ThreadPoolExecutor(max_workers=1) as pool:
        other = pool.submit(post_entry, second, entries.payout(uuid.uuid4(), eur, merchant, 9_710))
        wait_until_blocked(observer, second.info.backend_pid)
        first.commit()
        # The second payout got the lock after the commit and saw a balance of zero.
        assert other.result(timeout=30) is Outcome.INSUFFICIENT_FUNDS

    assert first.execute("SELECT balance_minor FROM accounts WHERE id = %s", (merchant,)).fetchone() == (0,)
    assert count(first, "journal_entries") == 2
    assert_ledger_is_sound(first)


def test_accounts_are_locked_in_ascending_id_order_whatever_the_line_order(
    first: psycopg.Connection, second: psycopg.Connection, observer: psycopg.Connection, eur: PlatformAccounts
) -> None:
    """The second writer's entry lists the higher account first. It must still wait for the
    lower account while holding nothing. If it locked in line order it would hold the higher
    account while it waits, and a writer coming the other way would deadlock with it."""
    low, high = sorted([eur.processor_receivable, eur.bank_cash])
    assert low < high
    entry = Entry(
        uuid.uuid4(),
        "SETTLEMENT",
        "settlement:lock-order",
        "EUR",
        (Line(high, "DEBIT", 100), Line(low, "CREDIT", 100)),
    )

    first.execute("SELECT id FROM accounts WHERE id = %s FOR UPDATE", (low,))
    with ThreadPoolExecutor(max_workers=1) as pool:
        other = pool.submit(post_entry, second, entry)
        wait_until_blocked(observer, second.info.backend_pid)
        # NOWAIT: an error at once if the second writer holds the higher account.
        first.execute("SELECT id FROM accounts WHERE id = %s FOR UPDATE NOWAIT", (high,))
        first.commit()
        assert other.result(timeout=30) is Outcome.POSTED
    assert_ledger_is_sound(first)


def test_two_connections_that_reverse_the_same_entry_write_one_reversal(
    first: psycopg.Connection, second: psycopg.Connection, observer: psycopg.Connection, eur: PlatformAccounts
) -> None:
    settlement = entries.settlement(uuid.uuid4(), eur, 500)
    assert post_entry(first, settlement) is Outcome.POSTED

    assert write_entry(first, entries.reversal(uuid.uuid4(), settlement)) is Outcome.POSTED
    with ThreadPoolExecutor(max_workers=1) as pool:
        other = pool.submit(post_reversal, second, uuid.uuid4(), settlement.id)
        wait_until_blocked(observer, second.info.backend_pid)
        first.commit()
        assert other.result(timeout=30) is Outcome.DUPLICATE

    assert first.execute("SELECT count(*) FROM journal_entries WHERE entry_type = 'REVERSAL'").fetchone() == (
        1,
    )
    assert_ledger_is_sound(first)


def test_two_connections_that_open_the_same_merchant_account_get_one_account(
    first: psycopg.Connection, second: psycopg.Connection, observer: psycopg.Connection
) -> None:
    merchant_id = uuid.uuid4()
    # The first connection has inserted the account and has not committed.
    first.execute(
        "INSERT INTO accounts (code, merchant_id, currency, normal_side, allow_negative, created_at) "
        "VALUES ('MERCHANT_PAYABLE', %s, 'EUR', 'CREDIT', false, now())",
        (merchant_id,),
    )
    with ThreadPoolExecutor(max_workers=1) as pool:
        other = pool.submit(open_merchant_account, second, merchant_id, "EUR")
        wait_until_blocked(observer, second.info.backend_pid)
        first.commit()
        account_id = other.result(timeout=30)

    rows = first.execute("SELECT id FROM accounts WHERE merchant_id = %s", (merchant_id,)).fetchall()
    assert rows == [(account_id,)]


def test_a_fault_updates_its_counters_in_ascending_id_order(
    source: SourceSettings, first: psycopg.Connection, observer: psycopg.Connection, eur: PlatformAccounts
) -> None:
    """Found by the verifier: two unbalanced-entry faults on the same two accounts, with debit
    and credit swapped, deadlocked when the counters were updated in line order."""
    low = faults.open_fault_merchant(first, eur, 10_000)
    high = faults.open_fault_merchant(first, eur, 10_000)
    assert low < high

    first.execute("SELECT id FROM accounts WHERE id = %s FOR UPDATE", (low,))
    with connect(source, SUPERUSER) as superuser, ThreadPoolExecutor(max_workers=1) as pool:
        # The fault's lines name the higher account first.
        other = pool.submit(faults.inject_unbalanced_entry, superuser, "EUR", high, low, 100, 90)
        wait_until_blocked(observer, superuser.info.backend_pid)
        # NOWAIT: an error at once if the fault holds the higher account while it waits.
        first.execute("SELECT id FROM accounts WHERE id = %s FOR UPDATE NOWAIT", (high,))
        first.commit()
        other.result(timeout=30)
