"""The ledger rules as queries over the source database. Each returns the rows that break
its rule, so an empty list means the rule holds. Tests use them to judge what the seeder
and the faults left behind."""

from __future__ import annotations

from typing import Any

import psycopg

Rows = list[tuple[Any, ...]]

# Entries with fewer than two lines, unequal debits and credits, or a line on an account in
# another currency (or on an account that does not exist).
UNBALANCED_ENTRIES = """
SELECT e.id::text
  FROM journal_entries e
  LEFT JOIN journal_lines l ON l.entry_id = e.id
  LEFT JOIN accounts a ON a.id = l.account_id
 GROUP BY e.id, e.currency
HAVING count(l.id) < 2
    OR coalesce(sum(l.amount_minor) FILTER (WHERE l.side = 'DEBIT'), 0)
       <> coalesce(sum(l.amount_minor) FILTER (WHERE l.side = 'CREDIT'), 0)
    OR count(l.id) FILTER (WHERE a.currency IS DISTINCT FROM e.currency) > 0
 ORDER BY 1
"""

# Each account's balance computed from its lines, on its normal side.
_BALANCE_FROM_LINES = """
SELECT a.id, a.code, a.allow_negative, a.balance_minor, a.held_minor, a.version,
       coalesce(sum(CASE WHEN l.side = a.normal_side THEN l.amount_minor ELSE -l.amount_minor END), 0)
           AS lines_balance,
       count(DISTINCT l.entry_id) AS entries
  FROM accounts a
  LEFT JOIN journal_lines l ON l.account_id = a.id
 GROUP BY a.id
"""

# Accounts that may not go negative and whose available balance is below zero, by the cached
# balance or by the lines.
ACCOUNTS_BELOW_ZERO = f"""
SELECT id, balance_minor, lines_balance, held_minor FROM ({_BALANCE_FROM_LINES}) AS b
 WHERE NOT allow_negative AND (balance_minor - held_minor < 0 OR lines_balance - held_minor < 0)
 ORDER BY id
"""

# Accounts whose cached balance differs from their lines.
CACHED_BALANCE_MISMATCHES = f"""
SELECT id, balance_minor, lines_balance FROM ({_BALANCE_FROM_LINES}) AS b
 WHERE balance_minor <> lines_balance
 ORDER BY id
"""

# Accounts whose version is not the number of entries that touch them. The seeder places no
# holds, so entries are the only thing that changes an account.
VERSION_MISMATCHES = f"""
SELECT id, version, entries FROM ({_BALANCE_FROM_LINES}) AS b
 WHERE version <> entries
 ORDER BY id
"""


def rows(conn: psycopg.Connection, query: str) -> Rows:
    return conn.execute(query.encode()).fetchall()


def assert_ledger_is_sound(conn: psycopg.Connection) -> None:
    assert rows(conn, UNBALANCED_ENTRIES) == []
    assert rows(conn, ACCOUNTS_BELOW_ZERO) == []
    assert rows(conn, CACHED_BALANCE_MISMATCHES) == []
    assert rows(conn, VERSION_MISMATCHES) == []
