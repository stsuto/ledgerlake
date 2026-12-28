"""Apply the source schema to a Postgres database, in the order `dev up` needs.

The SQL is in the numbered files next to this module. This module only decides who runs
which file, and skips a step whose result already exists, so that setup can be run again
after a stop (SPEC.md, "Architecture").

Order, and the role that runs each step:

    create_roles              superuser   001_roles.sql, then the passwords
    apply_schema              superuser   002_database_grants.sql
                              owner       003_ledger.sql, 004_ledgerlake.sql
    create_publication        owner       005_publication.sql
    insert_platform_accounts  app         006_platform_accounts.sql

Between the publication and the platform accounts, `dev up` creates the replication slot.
That step arrives with the stack in milestone 2.
"""

from __future__ import annotations

from pathlib import Path

import psycopg
from psycopg import sql

from source.connection import APP, LEDGER_ROLES, OWNER, SourceSettings, connect

SCHEMA_DIR = Path(__file__).resolve().parent
PUBLICATION = "ledgerlake"


def run_sql_file(conn: psycopg.Connection, name: str) -> None:
    """Run every statement of one SQL file on `conn`, inside the caller's transaction."""
    # Passed as bytes and without parameters, psycopg sends the text as one simple query, which
    # may hold several statements. Nothing in the files comes from user input.
    conn.execute((SCHEMA_DIR / name).read_bytes())


def create_roles(settings: SourceSettings) -> None:
    """Create the four roles if the cluster does not have them, and set their passwords."""
    with connect(settings, settings.superuser) as conn:
        existing = {
            row[0]
            for row in conn.execute(
                "SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)", (list(LEDGER_ROLES),)
            )
        }
        if not existing:
            run_sql_file(conn, "001_roles.sql")
        elif existing != set(LEDGER_ROLES):
            # Some roles but not all: an earlier setup was interrupted or changed by hand.
            # Guessing which is worse than stopping.
            raise RuntimeError(f"expected all of {LEDGER_ROLES} or none, found {sorted(existing)}")
        for role in LEDGER_ROLES:
            # A password cannot be a bound parameter of ALTER ROLE, so it is quoted on the client.
            conn.execute(
                sql.SQL("ALTER ROLE {} PASSWORD {}").format(
                    sql.Identifier(role), sql.Literal(settings.passwords[role])
                )
            )


def apply_schema(settings: SourceSettings) -> None:
    """Grant the roles their rights in this database, then create the tables as the owner."""
    with connect(settings, settings.superuser) as conn:
        run_sql_file(conn, "002_database_grants.sql")  # GRANT is safe to repeat
    with connect(settings, OWNER) as conn:
        if _exists(conn, "SELECT to_regclass('public.accounts') IS NOT NULL"):
            return
        # One transaction for both files: the schema is either all there or not there at all.
        run_sql_file(conn, "003_ledger.sql")
        run_sql_file(conn, "004_ledgerlake.sql")


def create_publication(settings: SourceSettings) -> None:
    """Create the publication of the four captured tables, as the owner."""
    with connect(settings, OWNER) as conn:
        if _exists(conn, "SELECT EXISTS (SELECT FROM pg_publication WHERE pubname = %s)", PUBLICATION):
            return
        run_sql_file(conn, "005_publication.sql")


def insert_platform_accounts(settings: SourceSettings) -> None:
    """Insert the twelve platform accounts. The SQL leaves an existing account alone."""
    with connect(settings, APP) as conn:
        run_sql_file(conn, "006_platform_accounts.sql")


def _exists(conn: psycopg.Connection, query: str, *params: str) -> bool:
    row = conn.execute(query.encode(), params or None).fetchone()
    assert row is not None
    return bool(row[0])
