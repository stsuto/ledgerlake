"""How the seeder writes one entry: the write protocol of SPEC.md, "Seeder".

One entry is one database transaction, in six steps. Every writer to the ledger tables
touches them in the same order (entry, then lines, then counters), and the checkpoint of a
run takes its table locks in that order too. That shared order is what rules out a deadlock
between a writer and the checkpoint.
"""

from __future__ import annotations

import enum
import uuid
from collections import defaultdict
from datetime import UTC, datetime

import psycopg

from source.seeder.entries import Entry, Line, PlatformAccounts, reversal
from source.seeder.money import balance_change


class Outcome(enum.Enum):
    POSTED = "posted"
    # An entry with this business key exists: it was written before. Nothing was written now.
    DUPLICATE = "duplicate"
    # A merchant account would go below zero. Nothing was written.
    INSUFFICIENT_FUNDS = "insufficient_funds"
    # A reversal named an entry that is not in the journal. Nothing was written.
    TARGET_MISSING = "target_missing"


def post_entry(conn: psycopg.Connection, entry: Entry) -> Outcome:
    """Write `entry` in one transaction: commit if it was posted, roll back otherwise."""
    try:
        outcome = write_entry(conn, entry)
        if outcome is Outcome.POSTED:
            # Step 6. The deferred triggers run here and reject an entry that is not balanced.
            conn.commit()
        else:
            conn.rollback()
        return outcome
    except BaseException:
        # Leave the connection usable and release the row locks, whatever went wrong.
        conn.rollback()
        raise


def write_entry(conn: psycopg.Connection, entry: Entry) -> Outcome:
    """Steps 1 to 5, in the caller's transaction. The caller commits or rolls back."""
    account_ids = sorted({line.account_id for line in entry.lines})

    # Step 1. Lock the row of every account involved, in ascending id order. Two entries that
    # share two accounts would otherwise each lock one and wait for the other: a deadlock.
    # With one global order, the second writer waits before it holds anything.
    # The lock also makes step 2 safe: no other writer can change these balances until this
    # transaction ends.
    locked = conn.execute(
        "SELECT id, normal_side, allow_negative, balance_minor, held_minor FROM accounts "
        "WHERE id = ANY(%s) ORDER BY id FOR UPDATE",
        (account_ids,),
    ).fetchall()
    if len(locked) != len(account_ids):
        raise ValueError(f"entry {entry.id} names an account that does not exist")

    # The net change of each account's balance if the entry is posted.
    normal_sides = {account_id: normal_side for account_id, normal_side, _, _, _ in locked}
    changes = dict.fromkeys(account_ids, 0)
    for line in entry.lines:
        changes[line.account_id] += balance_change(
            normal_sides[line.account_id], line.side, line.amount_minor
        )

    # Step 2. An account that may not go negative must still cover what the entry takes from
    # it. The database has a CHECK for the same rule; this check comes first so that an
    # ordinary shortage is a skipped entry and not an error.
    for account_id, _, allow_negative, balance_minor, held_minor in locked:
        if not allow_negative and balance_minor + changes[account_id] - held_minor < 0:
            return Outcome.INSUFFICIENT_FUNDS

    # Step 3. The unique business key makes posting idempotent: a second attempt to write the
    # same business event inserts nothing.
    inserted = conn.execute(
        "INSERT INTO journal_entries (id, entry_type, business_key, currency, reverses_entry_id, created_at) "
        "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (business_key) DO NOTHING RETURNING id",
        (
            entry.id,
            entry.entry_type,
            entry.business_key,
            entry.currency,
            entry.reverses_entry_id,
            datetime.now(UTC),
        ),
    ).fetchone()
    if inserted is None:
        return Outcome.DUPLICATE

    # Step 4.
    for line_no, line in enumerate(entry.lines, start=1):
        conn.execute(
            "INSERT INTO journal_lines (entry_id, line_no, account_id, side, amount_minor) "
            "VALUES (%s, %s, %s, %s, %s)",
            (entry.id, line_no, line.account_id, line.side, line.amount_minor),
        )

    # Step 5. One update per account, so change capture delivers one account event per account.
    for account_id in account_ids:
        conn.execute(
            "UPDATE accounts SET balance_minor = balance_minor + %s, version = version + 1 WHERE id = %s",
            (changes[account_id], account_id),
        )
    return Outcome.POSTED


def post_reversal(conn: psycopg.Connection, entry_id: uuid.UUID, original_entry_id: uuid.UUID) -> Outcome:
    """Reverse an entry that is in the journal. Reads it, mirrors its lines and posts the result."""
    try:
        original = read_entry(conn, original_entry_id)
        if original is None:
            conn.rollback()
            return Outcome.TARGET_MISSING
        return post_entry(conn, reversal(entry_id, original))
    except BaseException:
        conn.rollback()
        raise


def read_entry(conn: psycopg.Connection, entry_id: uuid.UUID) -> Entry | None:
    """Read one entry and its lines back from the journal. Journal rows never change."""
    header = conn.execute(
        "SELECT entry_type, business_key, currency, reverses_entry_id FROM journal_entries WHERE id = %s",
        (entry_id,),
    ).fetchone()
    if header is None:
        return None
    lines = conn.execute(
        "SELECT account_id, side, amount_minor FROM journal_lines WHERE entry_id = %s ORDER BY line_no",
        (entry_id,),
    ).fetchall()
    return Entry(
        id=entry_id,
        entry_type=header[0],
        business_key=header[1],
        currency=header[2],
        lines=tuple(Line(account_id, side, amount_minor) for account_id, side, amount_minor in lines),
        reverses_entry_id=header[3],
    )


def load_platform_accounts(conn: psycopg.Connection) -> dict[str, PlatformAccounts]:
    """The platform accounts the seeder posts to, by currency."""
    ids: dict[str, dict[str, int]] = defaultdict(dict)
    for account_id, code, currency in conn.execute(
        "SELECT id, code, currency FROM accounts WHERE merchant_id IS NULL"
    ):
        ids[currency][code] = account_id
    conn.commit()
    return {
        currency: PlatformAccounts(
            currency=currency,
            processor_receivable=by_code["PROCESSOR_RECEIVABLE"],
            bank_cash=by_code["BANK_CASH"],
            fee_revenue=by_code["FEE_REVENUE"],
        )
        for currency, by_code in ids.items()
    }


def open_merchant_account(conn: psycopg.Connection, merchant_id: uuid.UUID, currency: str) -> int:
    """Return the id of the merchant's payable account in `currency`, creating it if needed.

    Runs in its own transaction, before the first entry that uses the account. When two
    connections open the same account at once, the second waits for the first and then
    inserts nothing.
    """
    conn.execute(
        "INSERT INTO accounts (code, merchant_id, currency, normal_side, allow_negative, created_at) "
        "VALUES ('MERCHANT_PAYABLE', %s, %s, 'CREDIT', false, %s) "
        "ON CONFLICT (code, merchant_id, currency) DO NOTHING",
        (merchant_id, currency, datetime.now(UTC)),
    )
    row = conn.execute(
        "SELECT id FROM accounts WHERE code = 'MERCHANT_PAYABLE' AND merchant_id = %s AND currency = %s",
        (merchant_id, currency),
    ).fetchone()
    conn.commit()
    assert row is not None
    return int(row[0])
