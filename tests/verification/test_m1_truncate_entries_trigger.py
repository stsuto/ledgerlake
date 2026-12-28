"""Verifier, milestone 1: the truncate trigger of journal_entries itself fires.

A truncate of the entries must also name or cascade to the lines, so the trigger on
journal_lines rejects it as well. With only "is append-only" to look for, the trigger on
journal_entries can be dropped and nothing notices.
"""

from __future__ import annotations

import pytest
from psycopg import errors

from source.connection import OWNER, SourceSettings, connect


def test_the_truncate_trigger_of_the_entries_fires(source: SourceSettings) -> None:
    # Postgres fires the triggers in the order in which the tables are named.
    with (
        connect(source, OWNER) as conn,
        pytest.raises(errors.RestrictViolation, match="table journal_entries is append-only"),
    ):
        conn.execute("TRUNCATE journal_entries, journal_lines")
