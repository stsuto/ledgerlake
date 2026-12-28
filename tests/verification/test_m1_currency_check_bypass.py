"""Verifier, milestone 1, second pass: the one-currency rule reads the real tables too.

The balance check joins three tables. `test_m1_balance_check_bypass.py` shadows journal_lines;
here a temporary accounts or journal_entries claims a currency that the real row does not have.
"""

from __future__ import annotations

import uuid

import pytest
from psycopg import errors

from source.connection import APP, SourceSettings, connect
from tests import ledger_checks
from tests.source.sql_helpers import add_lines, platform_account

# An entry in EUR with both lines on USD accounts, and a temporary table that hides it.
SHADOWS = {
    "accounts": "CREATE TEMP TABLE accounts AS SELECT id, 'EUR'::text AS currency FROM public.accounts",
    "journal_entries": (
        "CREATE TEMP TABLE journal_entries AS SELECT id, 'USD'::text AS currency FROM public.journal_entries"
    ),
}


@pytest.mark.parametrize("shadowed", sorted(SHADOWS))
def test_a_temporary_table_does_not_hide_a_line_in_another_currency(
    source: SourceSettings, shadowed: str
) -> None:
    conn = connect(source, APP)
    try:
        cash = platform_account(conn, "BANK_CASH", "USD")
        receivable = platform_account(conn, "PROCESSOR_RECEIVABLE", "USD")
        entry_id = uuid.uuid4()
        conn.execute(
            "INSERT INTO public.journal_entries (id, entry_type, business_key, currency, created_at) "
            "VALUES (%s, 'TEST', %s, 'EUR', now())",
            (entry_id, f"test:{entry_id}"),
        )
        add_lines(conn, entry_id, [(cash, "DEBIT", 100), (receivable, "CREDIT", 100)])
        conn.execute(SHADOWS[shadowed].encode())
        with pytest.raises(errors.CheckViolation, match="on an account in another currency"):
            conn.commit()
    finally:
        conn.close()
    with connect(source, APP) as fresh:
        assert ledger_checks.rows(fresh, ledger_checks.UNBALANCED_ENTRIES) == []
