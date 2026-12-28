"""Milestone 1: what the database itself rejects and accepts, shown with direct SQL.

Every test here bypasses the seeder. The rules must hold for any writer.
"""

from __future__ import annotations

import psycopg
import pytest
from psycopg import errors

from source.connection import APP, OWNER, SourceSettings, connect
from tests.source.sql_helpers import add_lines, count, insert_entry, open_merchant_account, platform_account
from tests.support import SUPERUSER


def write_one_balanced_entry(source: SourceSettings) -> None:
    with connect(source, APP) as conn:
        cash, receivable = platform_account(conn, "BANK_CASH"), platform_account(conn, "PROCESSOR_RECEIVABLE")
        insert_entry(conn, [(cash, "DEBIT", 500), (receivable, "CREDIT", 500)])


def journal_counts(source: SourceSettings) -> tuple[int, int]:
    with connect(source, APP) as conn:
        return count(conn, "journal_entries"), count(conn, "journal_lines")


# --- balanced entries (L1), checked at COMMIT ---------------------------------------------


def test_an_unbalanced_entry_is_rejected_at_commit(source: SourceSettings) -> None:
    conn = connect(source, APP)
    cash, receivable = platform_account(conn, "BANK_CASH"), platform_account(conn, "PROCESSOR_RECEIVABLE")
    # The statements themselves succeed: an entry is unbalanced for a moment while it is written.
    insert_entry(conn, [(cash, "DEBIT", 100), (receivable, "CREDIT", 90)])
    with pytest.raises(errors.CheckViolation, match="is not balanced: debits 100 and credits 90"):
        conn.commit()
    conn.close()
    assert journal_counts(source) == (0, 0)


def test_an_entry_with_one_line_is_rejected_at_commit(source: SourceSettings) -> None:
    conn = connect(source, APP)
    insert_entry(conn, [(platform_account(conn, "BANK_CASH"), "DEBIT", 100)])
    with pytest.raises(errors.CheckViolation, match=r"has 1 line\(s\), at least two are required"):
        conn.commit()
    conn.close()
    assert journal_counts(source) == (0, 0)


def test_an_entry_with_no_lines_is_rejected_at_commit(source: SourceSettings) -> None:
    conn = connect(source, APP)
    insert_entry(conn, [])
    with pytest.raises(errors.CheckViolation, match=r"has 0 line\(s\)"):
        conn.commit()
    conn.close()
    assert journal_counts(source) == (0, 0)


def test_a_line_on_an_account_in_another_currency_is_rejected_at_commit(source: SourceSettings) -> None:
    conn = connect(source, APP)
    lines = [
        (platform_account(conn, "BANK_CASH", "EUR"), "DEBIT", 100),
        (platform_account(conn, "PROCESSOR_RECEIVABLE", "USD"), "CREDIT", 100),
    ]
    insert_entry(conn, lines, currency="EUR")
    with pytest.raises(errors.CheckViolation, match="on an account in another currency"):
        conn.commit()
    conn.close()
    assert journal_counts(source) == (0, 0)


def test_a_line_added_later_that_unbalances_an_old_entry_is_rejected(source: SourceSettings) -> None:
    with connect(source, APP) as conn:
        cash, receivable = platform_account(conn, "BANK_CASH"), platform_account(conn, "PROCESSOR_RECEIVABLE")
        entry_id = insert_entry(conn, [(cash, "DEBIT", 100), (receivable, "CREDIT", 100)])
    conn = connect(source, APP)
    add_lines(conn, entry_id, [(cash, "DEBIT", 1)], first_line_no=3)
    with pytest.raises(errors.CheckViolation, match="is not balanced: debits 101 and credits 100"):
        conn.commit()
    conn.close()
    assert journal_counts(source) == (1, 2)


# --- append-only journal (L2) -------------------------------------------------------------

CHANGES = [
    "UPDATE journal_entries SET entry_type = 'CHANGED'",
    "DELETE FROM journal_entries",
    "UPDATE journal_lines SET amount_minor = amount_minor + 1",
    "DELETE FROM journal_lines",
    "TRUNCATE journal_lines",
    "TRUNCATE journal_entries, journal_lines",
    "TRUNCATE journal_entries CASCADE",
]


@pytest.mark.parametrize("statement", CHANGES)
def test_the_seeders_role_has_no_privilege_to_change_the_journal(
    source: SourceSettings, statement: str
) -> None:
    write_one_balanced_entry(source)
    with connect(source, APP) as conn, pytest.raises(errors.InsufficientPrivilege):
        conn.execute(statement.encode())
    assert journal_counts(source) == (1, 2)


@pytest.mark.parametrize("role", [OWNER, SUPERUSER])
@pytest.mark.parametrize("statement", CHANGES)
def test_the_triggers_reject_a_journal_change_by_a_role_that_has_the_privilege(
    source: SourceSettings, role: str, statement: str
) -> None:
    write_one_balanced_entry(source)
    with connect(source, role) as conn, pytest.raises(errors.RestrictViolation, match="is append-only"):
        conn.execute(statement.encode())
    assert journal_counts(source) == (1, 2)


@pytest.mark.parametrize("role", [OWNER, SUPERUSER])
def test_truncating_only_the_entries_is_rejected_by_the_foreign_key(
    source: SourceSettings, role: str
) -> None:
    # Postgres checks the foreign key from journal_lines before it fires the truncate trigger.
    write_one_balanced_entry(source)
    with (
        connect(source, role) as conn,
        pytest.raises(errors.FeatureNotSupported, match="referenced in a foreign key"),
    ):
        conn.execute("TRUNCATE journal_entries")
    assert journal_counts(source) == (1, 2)


# --- what the database does not enforce ---------------------------------------------------


def test_a_balanced_entry_without_its_counter_updates_is_accepted(source: SourceSettings) -> None:
    # Nothing in the database ties balance_minor to the lines. The lake catches this (I7, S2).
    with connect(source, APP) as conn:
        cash, receivable = platform_account(conn, "BANK_CASH"), platform_account(conn, "PROCESSOR_RECEIVABLE")
        insert_entry(conn, [(cash, "DEBIT", 700), (receivable, "CREDIT", 700)])
    with connect(source, APP) as conn:
        assert journal_counts(source) == (1, 2)
        counters = conn.execute(
            "SELECT balance_minor, version FROM accounts WHERE id = ANY(%s)", ([cash, receivable],)
        ).fetchall()
    assert counters == [(0, 0), (0, 0)]


# --- constraints --------------------------------------------------------------------------


@pytest.mark.parametrize("amount_minor", [0, -5])
def test_a_line_amount_must_be_positive(source: SourceSettings, amount_minor: int) -> None:
    with connect(source, APP) as conn:
        cash, receivable = platform_account(conn, "BANK_CASH"), platform_account(conn, "PROCESSOR_RECEIVABLE")
        with pytest.raises(errors.CheckViolation, match="journal_lines_amount_minor_check"):
            insert_entry(conn, [(cash, "DEBIT", amount_minor), (receivable, "CREDIT", amount_minor)])


def test_a_business_key_is_unique(source: SourceSettings) -> None:
    with connect(source, APP) as conn:
        cash, receivable = platform_account(conn, "BANK_CASH"), platform_account(conn, "PROCESSOR_RECEIVABLE")
        lines = [(cash, "DEBIT", 100), (receivable, "CREDIT", 100)]
        insert_entry(conn, lines, business_key="capture:1")
        conn.commit()
        with pytest.raises(errors.UniqueViolation, match="journal_entries_business_key_key"):
            insert_entry(conn, lines, business_key="capture:1")


def test_an_entry_is_reversed_at_most_once(source: SourceSettings) -> None:
    with connect(source, APP) as conn:
        cash, receivable = platform_account(conn, "BANK_CASH"), platform_account(conn, "PROCESSOR_RECEIVABLE")
        original = insert_entry(conn, [(cash, "DEBIT", 100), (receivable, "CREDIT", 100)])
        mirrored = [(cash, "CREDIT", 100), (receivable, "DEBIT", 100)]
        insert_entry(conn, mirrored, reverses_entry_id=original)
        conn.commit()
        with pytest.raises(errors.UniqueViolation, match="journal_entries_reverses_entry_id_key"):
            insert_entry(conn, mirrored, reverses_entry_id=original)


def test_a_merchant_account_cannot_go_below_zero(source: SourceSettings) -> None:
    with connect(source, APP) as conn:
        merchant = open_merchant_account(conn)
        conn.commit()
        with pytest.raises(errors.CheckViolation, match="accounts_available_not_negative"):
            conn.execute("UPDATE accounts SET balance_minor = -1 WHERE id = %s", (merchant,))


def test_a_platform_account_can_go_below_zero(source: SourceSettings) -> None:
    with connect(source, APP) as conn:
        cash = platform_account(conn, "BANK_CASH")
        conn.execute("UPDATE accounts SET balance_minor = -1 WHERE id = %s", (cash,))


@pytest.mark.parametrize("currency", ["GBP", "eur", ""])
def test_only_the_three_currencies_exist(source: SourceSettings, currency: str) -> None:
    with (
        connect(source, APP) as conn,
        pytest.raises(errors.CheckViolation, match="journal_entries_currency_check"),
    ):
        insert_entry(conn, [], currency=currency)


def test_one_account_per_code_owner_and_currency(source: SourceSettings) -> None:
    # NULLS NOT DISTINCT: the platform's NULL owner counts as equal to itself.
    with connect(source, APP) as conn, pytest.raises(errors.UniqueViolation):
        conn.execute(
            "INSERT INTO accounts (code, merchant_id, currency, normal_side, allow_negative, created_at) "
            "VALUES ('BANK_CASH', NULL, 'EUR', 'DEBIT', true, now())"
        )


def test_psycopg_reports_the_commit_error_and_leaves_nothing_behind(source: SourceSettings) -> None:
    # The seeder relies on this: a rejected commit is an exception, never a silent rollback.
    conn = connect(source, APP)
    cash = platform_account(conn, "BANK_CASH")
    insert_entry(conn, [(cash, "DEBIT", 1), (cash, "CREDIT", 2)])
    with pytest.raises(psycopg.Error):
        conn.commit()
    assert conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
    conn.close()
