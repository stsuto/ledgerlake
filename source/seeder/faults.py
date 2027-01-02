"""Deliberately broken data, written to Postgres so that change capture delivers it like any
other source transaction (SPEC.md, "Seeder"). Faults are never injected into bronze.

Rules every fault follows:

- It uses merchant accounts opened and funded for the purpose (`open_fault_merchant`), so the
  platform accounts stay fully checked.
- It writes in the same order as the seeder: entry, then lines, then counters.
- Its business key starts with `fault:`, and the seeder refuses to reverse such an entry.

Each entry is typed CAPTURE: the lake's contract accepts only the four known entry types, and
an unknown type would be caught by the wrong check.
"""

from __future__ import annotations

import uuid
from datetime import UTC, datetime

import psycopg

from source.connection import APP, OWNER, SourceSettings, connect
from source.seeder import entries
from source.seeder.entries import CAPTURE, FAULT_KEY_PREFIX, Entry, Line, PlatformAccounts
from source.seeder.money import CREDIT, DEBIT, balance_change
from source.seeder.posting import Outcome, load_platform_accounts, open_merchant_account, post_entry

# An account id that never exists: ids are generated from 1 upwards.
MISSING_ACCOUNT_ID = -1

UNBALANCED = "unbalanced"
MISSING_ACCOUNT = "missing-account"
MISSING_COUNTERS = "missing-counters"
DELETE_LINE = "delete-line"
CHANGE_TYPE = "change-type"
FAULTS = (UNBALANCED, MISSING_ACCOUNT, MISSING_COUNTERS, DELETE_LINE, CHANGE_TYPE)
RESTORE_TYPE = "restore-type"  # puts back what CHANGE_TYPE did, and writes no entry

# The type of journal_lines.amount_minor, as it should be and as the fault makes it.
AMOUNT_TYPE = "bigint"
CHANGED_AMOUNT_TYPE = "numeric(20,2)"


def inject(settings: SourceSettings, fault: str) -> uuid.UUID:
    """Write one fault, on two new fault merchants in EUR. Returns the id of the broken entry."""
    if fault == CHANGE_TYPE:
        require_unchanged_amount_type(settings)
    with connect(settings, APP) as app, connect(settings, settings.superuser) as superuser:
        platform = load_platform_accounts(app)["EUR"]
        first = open_fault_merchant(app, platform, 10_000)
        second = open_fault_merchant(app, platform, 10_000)
        if fault == UNBALANCED:
            return inject_unbalanced_entry(superuser, "EUR", first, second, 100, 90)
        if fault == MISSING_ACCOUNT:
            return inject_line_on_missing_account(superuser, "EUR", first, 50)
        if fault == MISSING_COUNTERS:
            return inject_missing_counter_updates(app, "EUR", first, second, 300)
        if fault == CHANGE_TYPE:
            # Only now, with both merchants funded. The funding touches platform accounts, and what is
            # written while the type is changed goes to quarantine: they would be degraded for good.
            set_amount_type(settings, CHANGED_AMOUNT_TYPE)
            return post_balanced_entry(app, CHANGE_TYPE, "EUR", first, second, 100)
        if fault == DELETE_LINE:
            entry_id = post_balanced_entry(app, DELETE_LINE, "EUR", first, second, 400)
            delete_line(superuser, entry_id)
            return entry_id
        raise ValueError(f"unknown fault {fault!r}")


def open_fault_merchant(app_conn: psycopg.Connection, platform: PlatformAccounts, capture_minor: int) -> int:
    """Open a new merchant's account and fund it with one ordinary capture, as ledger_app.

    Returns the account id. Its balance is `capture_minor` less the capture fee.
    """
    account_id = open_merchant_account(app_conn, uuid.uuid4(), platform.currency)
    outcome = post_entry(app_conn, entries.capture(uuid.uuid4(), platform, account_id, capture_minor))
    assert outcome is Outcome.POSTED
    return account_id


def inject_unbalanced_entry(
    superuser_conn: psycopg.Connection,
    currency: str,
    debit_account_id: int,
    credit_account_id: int,
    debit_minor: int,
    credit_minor: int,
) -> uuid.UUID:
    """An entry whose debits and credits differ. The counters are updated to match the lines,
    so only the entry itself is wrong. Both accounts are fault merchants' accounts."""
    if debit_minor == credit_minor:
        raise ValueError("an unbalanced entry needs two different amounts")
    lines = [Line(debit_account_id, DEBIT, debit_minor), Line(credit_account_id, CREDIT, credit_minor)]
    return _write_in_replica_session(superuser_conn, "unbalanced", currency, lines)


def inject_line_on_missing_account(
    superuser_conn: psycopg.Connection, currency: str, merchant_account_id: int, amount_minor: int
) -> uuid.UUID:
    """A balanced entry with one line on an account that does not exist and one on a fault
    merchant's account, whose counter is updated."""
    lines = [
        Line(MISSING_ACCOUNT_ID, DEBIT, amount_minor),
        Line(merchant_account_id, CREDIT, amount_minor),
    ]
    return _write_in_replica_session(superuser_conn, "missing-account", currency, lines)


def inject_missing_counter_updates(
    app_conn: psycopg.Connection,
    currency: str,
    debit_account_id: int,
    credit_account_id: int,
    amount_minor: int,
) -> uuid.UUID:
    """A balanced entry whose account counters are not updated, written as ledger_app in an
    ordinary session. The database accepts it: nothing there ties a balance to its lines."""
    lines = [Line(debit_account_id, DEBIT, amount_minor), Line(credit_account_id, CREDIT, amount_minor)]
    try:
        entry_id = _insert_entry_and_lines(app_conn, "missing-counters", currency, lines)
        app_conn.commit()
        return entry_id
    except BaseException:
        app_conn.rollback()
        raise


def post_balanced_entry(
    app_conn: psycopg.Connection,
    fault: str,
    currency: str,
    debit_account_id: int,
    credit_account_id: int,
    amount_minor: int,
) -> uuid.UUID:
    """A sound entry between two fault merchants, written like any other. What is wrong with it is done
    before or after."""
    entry_id = uuid.uuid4()
    lines = (Line(debit_account_id, DEBIT, amount_minor), Line(credit_account_id, CREDIT, amount_minor))
    entry = Entry(entry_id, CAPTURE, f"{FAULT_KEY_PREFIX}{fault}:{entry_id}", currency, lines)
    outcome = post_entry(app_conn, entry)
    if outcome is not Outcome.POSTED:
        raise ValueError(f"the entry was not posted: {outcome.value}")
    return entry_id


def set_amount_type(settings: SourceSettings, sql_type: str) -> None:
    """Change the type of `journal_lines.amount_minor`, as the owner of the table. Postgres rewrites the
    table for it, and change capture sees none of that: no row has changed."""
    assert sql_type in (AMOUNT_TYPE, CHANGED_AMOUNT_TYPE)
    with connect(settings, OWNER) as owner:
        owner.execute(f"ALTER TABLE journal_lines ALTER COLUMN amount_minor TYPE {sql_type}".encode())


def require_unchanged_amount_type(settings: SourceSettings) -> None:
    """A second `change-type` would fund its merchants while the type is changed already."""
    with connect(settings, APP) as app:
        row = app.execute(
            "SELECT data_type FROM information_schema.columns "
            "WHERE table_name = 'journal_lines' AND column_name = 'amount_minor'"
        ).fetchone()
    if row != (AMOUNT_TYPE,):
        raise SystemExit(
            "dev fault: the type is changed already. Put it back first: "
            "`uv run ledgerlake dev fault restore-type`"
        )


def delete_line(superuser_conn: psycopg.Connection, entry_id: uuid.UUID) -> int:
    """Delete the first line of an entry, in a transaction that does nothing else. Returns the line's id.

    The account keeps its balance, so in the source the balance and the lines now disagree."""
    try:
        # Without the trigger that rejects every delete. Until the commit only, as above.
        superuser_conn.execute("SET LOCAL session_replication_role = replica")
        deleted = superuser_conn.execute(
            "DELETE FROM journal_lines WHERE entry_id = %s AND line_no = 1 RETURNING id", (entry_id,)
        ).fetchone()
        if deleted is None:
            raise ValueError(f"entry {entry_id} has no first line")
        superuser_conn.commit()
        return int(deleted[0])
    except BaseException:
        superuser_conn.rollback()
        raise


def _write_in_replica_session(
    superuser_conn: psycopg.Connection, fault: str, currency: str, lines: list[Line]
) -> uuid.UUID:
    """Write an entry that the triggers and foreign keys would reject, with them switched off."""
    try:
        # `replica` is what a logical replication subscriber runs with: ordinary triggers and
        # foreign keys do not fire, CHECK and UNIQUE constraints still hold. Only a superuser
        # may set it. LOCAL limits it to this transaction, so the connection is not left in a
        # state where a later, honest write would also skip the triggers.
        superuser_conn.execute("SET LOCAL session_replication_role = replica")
        entry_id = _insert_entry_and_lines(superuser_conn, fault, currency, lines)
        # Counters last, one account at a time in ascending id order. Two faults on the same
        # two accounts would otherwise each lock one and wait for the other.
        for account_id in sorted({line.account_id for line in lines} - {MISSING_ACCOUNT_ID}):
            normal_side = superuser_conn.execute(
                "SELECT normal_side FROM accounts WHERE id = %s FOR UPDATE", (account_id,)
            ).fetchone()
            if normal_side is None:
                raise ValueError(f"account {account_id} does not exist")
            change = sum(
                balance_change(normal_side[0], line.side, line.amount_minor)
                for line in lines
                if line.account_id == account_id
            )
            superuser_conn.execute(
                "UPDATE accounts SET balance_minor = balance_minor + %s, version = version + 1 WHERE id = %s",
                (change, account_id),
            )
        superuser_conn.commit()
        return entry_id
    except BaseException:
        superuser_conn.rollback()
        raise


def _insert_entry_and_lines(
    conn: psycopg.Connection, fault: str, currency: str, lines: list[Line]
) -> uuid.UUID:
    entry_id = uuid.uuid4()
    conn.execute(
        "INSERT INTO journal_entries (id, entry_type, business_key, currency, created_at) "
        "VALUES (%s, %s, %s, %s, %s)",
        (entry_id, CAPTURE, f"{FAULT_KEY_PREFIX}{fault}:{entry_id}", currency, datetime.now(UTC)),
    )
    for line_no, line in enumerate(lines, start=1):
        conn.execute(
            "INSERT INTO journal_lines (entry_id, line_no, account_id, side, amount_minor) "
            "VALUES (%s, %s, %s, %s, %s)",
            (entry_id, line_no, line.account_id, line.side, line.amount_minor),
        )
    return entry_id
