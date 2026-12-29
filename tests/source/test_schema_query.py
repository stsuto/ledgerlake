"""The query that an incident report gives for C5 finds what the run found."""

from __future__ import annotations

from psycopg.rows import dict_row

from lake.audit.reproduce import schema_query
from lake.audit.source_schema import offending_columns
from source.connection import OWNER, RUN, SourceSettings, connect


def test_the_query_for_c5_returns_the_offending_columns(source: SourceSettings) -> None:
    with connect(source, OWNER) as conn:
        conn.execute("ALTER TABLE journal_lines ALTER COLUMN amount_minor TYPE numeric")
        conn.execute("ALTER TABLE accounts RENAME COLUMN code TO name")

    with connect(source, RUN) as conn:
        found = offending_columns(conn)
        reproduced = conn.cursor(row_factory=dict_row).execute(schema_query().encode()).fetchall()

    assert [(row["table_name"], row["column_name"]) for row in found] == [
        ("accounts", "code"),
        ("accounts", "name"),
        ("journal_lines", "amount_minor"),
    ]
    assert reproduced == found
