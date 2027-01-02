"""Milestone 1: "the three MVP faults in Postgres exist". Milestone 5a adds to them.

Each fault commits in Postgres and leaves exactly the damage it is named for, on fault
merchants' accounts only.
"""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from typing import Any

import psycopg
import pytest

from lake.audit.source_schema import offending_columns
from source.connection import APP, RUN, SourceSettings, connect
from source.seeder import faults
from source.seeder.entries import PlatformAccounts
from source.seeder.posting import Outcome, load_platform_accounts, post_reversal, read_entry
from tests import ledger_checks
from tests.source.sql_helpers import insert_entry
from tests.support import SUPERUSER


@pytest.fixture
def app(source: SourceSettings) -> Iterator[psycopg.Connection]:
    with connect(source, APP) as conn:
        yield conn


@pytest.fixture
def superuser(source: SourceSettings) -> Iterator[psycopg.Connection]:
    with connect(source, SUPERUSER) as conn:
        yield conn


@pytest.fixture
def eur(app: psycopg.Connection) -> PlatformAccounts:
    return load_platform_accounts(app)["EUR"]


def balance_and_version(conn: psycopg.Connection, account_id: int) -> tuple[int, int]:
    row = conn.execute("SELECT balance_minor, version FROM accounts WHERE id = %s", (account_id,)).fetchone()
    assert row is not None
    conn.commit()
    return int(row[0]), int(row[1])


def platform_mismatches(conn: psycopg.Connection) -> list[tuple[object, ...]]:
    """Platform accounts whose cached balance differs from their lines."""
    platform_ids = {row[0] for row in conn.execute("SELECT id FROM accounts WHERE merchant_id IS NULL")}
    return [
        row
        for row in ledger_checks.rows(conn, ledger_checks.CACHED_BALANCE_MISMATCHES)
        if row[0] in platform_ids
    ]


def test_a_fault_merchant_is_a_new_funded_merchant_account(
    app: psycopg.Connection, eur: PlatformAccounts
) -> None:
    account_id = faults.open_fault_merchant(app, eur, 10_000)
    row = app.execute(
        "SELECT code, currency, balance_minor, version FROM accounts WHERE id = %s", (account_id,)
    ).fetchone()
    assert row == ("MERCHANT_PAYABLE", "EUR", 9_710, 1)
    # Funding is an ordinary capture: the ledger is still sound.
    ledger_checks.assert_ledger_is_sound(app)


def test_unbalanced_entry(
    app: psycopg.Connection, superuser: psycopg.Connection, eur: PlatformAccounts
) -> None:
    debit_account = faults.open_fault_merchant(app, eur, 10_000)
    credit_account = faults.open_fault_merchant(app, eur, 10_000)

    entry_id = faults.inject_unbalanced_entry(superuser, "EUR", debit_account, credit_account, 100, 90)

    # The entry is in the journal and is the only unbalanced one.
    assert ledger_checks.rows(app, ledger_checks.UNBALANCED_ENTRIES) == [(str(entry_id),)]
    entry = read_entry(app, entry_id)
    assert entry is not None
    assert [(line.side, line.amount_minor) for line in entry.lines] == [("DEBIT", 100), ("CREDIT", 90)]
    assert entry.business_key == f"fault:unbalanced:{entry_id}"
    # The counters match the lines, so only the entry is wrong (I1 and I6 fail, I7 and S2 pass).
    assert balance_and_version(app, debit_account) == (9_610, 2)
    assert balance_and_version(app, credit_account) == (9_800, 2)
    assert ledger_checks.rows(app, ledger_checks.CACHED_BALANCE_MISMATCHES) == []
    assert ledger_checks.rows(app, ledger_checks.VERSION_MISMATCHES) == []
    assert ledger_checks.rows(app, ledger_checks.ACCOUNTS_BELOW_ZERO) == []


def test_line_on_a_missing_account(
    app: psycopg.Connection, superuser: psycopg.Connection, eur: PlatformAccounts
) -> None:
    merchant = faults.open_fault_merchant(app, eur, 10_000)

    entry_id = faults.inject_line_on_missing_account(superuser, "EUR", merchant, 50)

    lines = app.execute(
        "SELECT l.account_id, l.side, l.amount_minor, a.id IS NULL FROM journal_lines l "
        "LEFT JOIN accounts a ON a.id = l.account_id WHERE l.entry_id = %s ORDER BY l.line_no",
        (entry_id,),
    ).fetchall()
    # Balanced, with one line on an account that is not there.
    assert lines == [(-1, "DEBIT", 50, True), (merchant, "CREDIT", 50, False)]
    # The existing account's counter was updated.
    assert balance_and_version(app, merchant) == (9_760, 2)
    assert ledger_checks.rows(app, ledger_checks.CACHED_BALANCE_MISMATCHES) == []


def test_missing_counter_updates(app: psycopg.Connection, eur: PlatformAccounts) -> None:
    debit_account = faults.open_fault_merchant(app, eur, 10_000)
    credit_account = faults.open_fault_merchant(app, eur, 10_000)

    # Written by ledger_app in an ordinary session: the database accepts it.
    entry_id = faults.inject_missing_counter_updates(app, "EUR", debit_account, credit_account, 300)

    # The entry is balanced ...
    assert read_entry(app, entry_id) is not None
    assert ledger_checks.rows(app, ledger_checks.UNBALANCED_ENTRIES) == []
    # ... and the two cached balances no longer equal the lines.
    assert balance_and_version(app, debit_account) == (9_710, 1)
    assert balance_and_version(app, credit_account) == (9_710, 1)
    assert ledger_checks.rows(app, ledger_checks.CACHED_BALANCE_MISMATCHES) == [
        (debit_account, 9_710, 9_410),
        (credit_account, 9_710, 10_010),
    ]


def amounts(conn: psycopg.Connection) -> dict[int, tuple[int, str]]:
    """The account and the amount of every line, by line id."""
    rows = conn.execute("SELECT id, account_id, amount_minor::text FROM journal_lines").fetchall()
    conn.commit()
    return {row[0]: (row[1], row[2]) for row in rows}


def schema_mismatches(source: SourceSettings) -> list[dict[str, Any]]:
    """What C5 finds, asked as the run asks it: the seeder's role may not see every captured table."""
    with connect(source, RUN) as conn:
        return offending_columns(conn)


def test_changed_type_and_back(
    source: SourceSettings, app: psycopg.Connection, eur: PlatformAccounts
) -> None:
    entry_id = faults.inject(source, faults.CHANGE_TYPE)

    [changed] = schema_mismatches(source)
    assert (changed["column_name"], changed["found"]) == ("amount_minor", "numeric NOT NULL")
    # The merchants were funded before the change, and only the entry came after it. Postgres writes every
    # row again when the type changes, so the six lines of the two fundings have one transaction id.
    written = app.execute("SELECT xmin::text::bigint, count(*) FROM journal_lines GROUP BY 1 ORDER BY 1")
    assert [count for _, count in written] == [6, 2]
    on_entry = {
        row[0] for row in app.execute("SELECT account_id FROM journal_lines WHERE entry_id = %s", (entry_id,))
    }
    platform = {eur.processor_receivable, eur.bank_cash, eur.fee_revenue}
    assert len(on_entry) == 2
    assert not on_entry & platform
    assert all(amount.endswith(".00") for _, amount in amounts(app).values())
    ledger_checks.assert_ledger_is_sound(app)
    app.commit()

    # A second time is refused before anything is written.
    before = amounts(app)
    with pytest.raises(SystemExit, match="restore-type"):
        faults.inject(source, faults.CHANGE_TYPE)
    assert amounts(app) == before

    faults.set_amount_type(source, faults.AMOUNT_TYPE)
    assert schema_mismatches(source) == []
    assert amounts(app) == {line: (account, text[:-3]) for line, (account, text) in before.items()}


def test_delete_of_a_line(
    app: psycopg.Connection, superuser: psycopg.Connection, eur: PlatformAccounts
) -> None:
    debit_account = faults.open_fault_merchant(app, eur, 10_000)
    credit_account = faults.open_fault_merchant(app, eur, 10_000)

    entry_id = faults.post_balanced_entry(app, "delete-line", "EUR", debit_account, credit_account, 400)

    # Until here it is an entry like any other.
    ledger_checks.assert_ledger_is_sound(app)
    app.commit()
    written = app.execute("SELECT xmin::text, id FROM journal_lines WHERE line_no = 2 ORDER BY id").fetchall()
    lines = app.execute("SELECT count(*) FROM journal_lines").fetchone()
    app.commit()

    line_id = faults.delete_line(superuser, entry_id)

    left = app.execute(
        "SELECT line_no, account_id, side, amount_minor FROM journal_lines WHERE entry_id = %s", (entry_id,)
    ).fetchall()
    assert left == [(2, credit_account, "CREDIT", 400)]
    assert app.execute("SELECT count(*) FROM journal_lines WHERE id = %s", (line_id,)).fetchone() == (0,)
    # Nothing else has changed: no other line, and no balance.
    assert lines is not None
    assert app.execute("SELECT count(*) FROM journal_lines").fetchone() == (lines[0] - 1,)
    again = app.execute("SELECT xmin::text, id FROM journal_lines WHERE line_no = 2 ORDER BY id").fetchall()
    assert again == written
    assert balance_and_version(app, debit_account) == (9_310, 2)
    assert balance_and_version(app, credit_account) == (10_110, 2)
    assert superuser.execute("SHOW session_replication_role").fetchone() == ("origin",)
    # A line that is not there is an error, and not a fault that did nothing.
    with pytest.raises(ValueError, match="has no first line"):
        faults.delete_line(superuser, entry_id)


def test_no_fault_touches_a_platform_account(
    app: psycopg.Connection, superuser: psycopg.Connection, eur: PlatformAccounts
) -> None:
    first = faults.open_fault_merchant(app, eur, 10_000)
    second = faults.open_fault_merchant(app, eur, 10_000)
    ids = [
        faults.inject_unbalanced_entry(superuser, "EUR", first, second, 100, 90),
        faults.inject_line_on_missing_account(superuser, "EUR", first, 50),
        faults.inject_missing_counter_updates(app, "EUR", first, second, 300),
        faults.post_balanced_entry(app, "delete-line", "EUR", first, second, 400),
    ]
    faults.delete_line(superuser, ids[-1])
    on_platform = app.execute(
        "SELECT count(*) FROM journal_lines l JOIN accounts a ON a.id = l.account_id "
        "WHERE l.entry_id = ANY(%s) AND a.merchant_id IS NULL",
        (ids,),
    ).fetchone()
    assert on_platform == (0,)
    assert platform_mismatches(app) == []


def test_the_triggers_are_back_on_after_a_fault(
    app: psycopg.Connection, superuser: psycopg.Connection, eur: PlatformAccounts
) -> None:
    # The replica setting is LOCAL to the fault's transaction. The same connection must not be
    # able to write a second unbalanced entry by accident.
    merchant = faults.open_fault_merchant(app, eur, 10_000)
    faults.inject_line_on_missing_account(superuser, "EUR", merchant, 50)

    assert superuser.execute("SHOW session_replication_role").fetchone() == ("origin",)
    insert_entry(superuser, [(eur.bank_cash, "DEBIT", 100), (eur.processor_receivable, "CREDIT", 90)])
    with pytest.raises(psycopg.errors.CheckViolation, match="is not balanced"):
        superuser.commit()


def test_a_fault_needs_a_superuser(app: psycopg.Connection, eur: PlatformAccounts) -> None:
    merchant = faults.open_fault_merchant(app, eur, 10_000)
    with pytest.raises(psycopg.errors.InsufficientPrivilege):
        faults.inject_line_on_missing_account(app, "EUR", merchant, 50)
    assert balance_and_version(app, merchant) == (9_710, 1)


def test_check_constraints_still_hold_in_a_fault_session(
    app: psycopg.Connection, superuser: psycopg.Connection, eur: PlatformAccounts
) -> None:
    # `replica` switches off triggers and foreign keys, not CHECK: a fault cannot overdraw.
    debit_account = faults.open_fault_merchant(app, eur, 10_000)
    credit_account = faults.open_fault_merchant(app, eur, 10_000)
    with pytest.raises(psycopg.errors.CheckViolation, match="accounts_available_not_negative"):
        faults.inject_unbalanced_entry(superuser, "EUR", debit_account, credit_account, 9_711, 1)
    assert ledger_checks.rows(app, ledger_checks.UNBALANCED_ENTRIES) == []


def test_the_seeder_never_reverses_an_injected_entry(
    app: psycopg.Connection, superuser: psycopg.Connection, eur: PlatformAccounts
) -> None:
    first = faults.open_fault_merchant(app, eur, 10_000)
    second = faults.open_fault_merchant(app, eur, 10_000)
    entry_id = faults.inject_unbalanced_entry(superuser, "EUR", first, second, 100, 90)
    with pytest.raises(ValueError, match="injected as a fault"):
        post_reversal(app, uuid.uuid4(), entry_id)
    assert post_reversal(app, uuid.uuid4(), uuid.uuid4()) is Outcome.TARGET_MISSING
