"""Verifier, milestone 1: the balance check must read the real journal, whatever the session does.

SPEC.md, "Source contract": the database enforces balanced entries "for every writer, including
SQL that bypasses the seeder". A trigger function that names its tables without a schema, and
that does not fix its own search_path, resolves them in the session's temporary schema first.
A session can then show the check a balanced copy while it commits an unbalanced entry.
"""

from __future__ import annotations

import uuid

import psycopg
import pytest
from psycopg import errors

from source.connection import APP, OWNER, SourceSettings, connect
from tests import ledger_checks
from tests.source.sql_helpers import platform_account
from tests.support import SUPERUSER

# The columns the balance check reads.
SHADOW_LINES = (
    "CREATE TEMP TABLE journal_lines "
    "(id bigint, entry_id uuid, account_id bigint, side text, amount_minor bigint)"
)


def unbalanced_entries(source: SourceSettings) -> ledger_checks.Rows:
    # A new session: it has no temporary tables, so it reads the real journal.
    with connect(source, SUPERUSER) as conn:
        return ledger_checks.rows(conn, ledger_checks.UNBALANCED_ENTRIES)


def commit_real_lines_behind_a_balanced_shadow(
    conn: psycopg.Connection, real_lines: list[tuple[str, int]]
) -> None:
    cash, receivable = platform_account(conn, "BANK_CASH"), platform_account(conn, "PROCESSOR_RECEIVABLE")
    entry_id = uuid.uuid4()
    conn.execute(SHADOW_LINES)
    conn.execute(
        "INSERT INTO public.journal_entries (id, entry_type, business_key, currency, created_at) "
        "VALUES (%s, 'TEST', %s, 'EUR', now())",
        (entry_id, f"test:{entry_id}"),
    )
    for line_no, (side, amount_minor) in enumerate(real_lines, start=1):
        conn.execute(
            "INSERT INTO public.journal_lines (entry_id, line_no, account_id, side, amount_minor) "
            "VALUES (%s, %s, %s, %s, %s)",
            (entry_id, line_no, cash, side, amount_minor),
        )
    conn.execute(
        "INSERT INTO pg_temp.journal_lines VALUES (1, %s, %s, 'DEBIT', 1), (2, %s, %s, 'CREDIT', 1)",
        (entry_id, cash, entry_id, receivable),
    )
    conn.commit()


@pytest.mark.parametrize("role", [APP, OWNER, SUPERUSER])
@pytest.mark.parametrize(
    "real_lines",
    [[("DEBIT", 100), ("CREDIT", 90)], [("DEBIT", 100)]],
    ids=["unbalanced", "one-line"],
)
def test_a_temporary_table_does_not_hide_a_broken_entry_from_the_check(
    source: SourceSettings, role: str, real_lines: list[tuple[str, int]]
) -> None:
    conn = connect(source, role)
    try:
        # Refusing the temporary table is as good an answer as seeing through it.
        with pytest.raises((errors.CheckViolation, errors.InsufficientPrivilege)):
            commit_real_lines_behind_a_balanced_shadow(conn, real_lines)
    finally:
        conn.close()
    assert unbalanced_entries(source) == []
