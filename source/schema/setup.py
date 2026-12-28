"""Apply the source schema to a Postgres database, in the order `dev up` needs.

The SQL is in the numbered files next to this module. This module only decides who runs
which file, and skips a step whose result already exists, so that setup can be run again
after a stop (SPEC.md, "Architecture").

Order, and the role that runs each step:

    create_roles              superuser   001_roles.sql, then the passwords
    apply_schema              superuser   002_database_grants.sql
                              owner       003_ledger.sql, 004_ledgerlake.sql
    create_publication        owner       005_publication.sql
    create_slot               cdc         the logical replication slot
    insert_platform_accounts  app         006_platform_accounts.sql
"""

from __future__ import annotations

from pathlib import Path

import psycopg
from psycopg import sql

from source.connection import APP, CDC, LEDGER_ROLES, OWNER, SourceSettings, connect

SCHEMA_DIR = Path(__file__).resolve().parent
PUBLICATION = "ledgerlake"
SLOT = "ledgerlake"


class SlotMissing(Exception):
    """The replication slot does not exist, so changes are not being kept for Debezium."""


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


def create_slot(settings: SourceSettings, slot: str = SLOT) -> None:
    """Create the logical replication slot, as Debezium's role, before the first row is written.

    From this moment Postgres keeps every change until Debezium has read it, so the change
    stream holds every row and no initial snapshot is needed.
    """
    with connect(settings, CDC, autocommit=True) as conn:
        if _slot_exists(conn, slot):
            return
        # A slot starts at the current position. If rows exist, the slot was lost after they
        # were written, and a new one would skip whatever Debezium had not read yet. Creating it
        # here would turn a loud failure into a silent gap.
        if _exists(conn, "SELECT EXISTS (SELECT FROM accounts)"):
            raise SlotMissing(
                f"replication slot {slot} does not exist, but the source already has rows. A new slot "
                "would miss changes. Start over with `uv run ledgerlake dev down`, then `dev up`."
            )
        conn.execute("SELECT pg_create_logical_replication_slot(%s, 'pgoutput')", (slot,))


def require_slot(settings: SourceSettings, slot: str = SLOT) -> None:
    """Raise unless the slot exists in this database."""
    with connect(settings, CDC, autocommit=True) as conn:
        if not _slot_exists(conn, slot):
            raise SlotMissing(f"replication slot {slot} does not exist in database {settings.database}")


def slot_is_active(settings: SourceSettings, slot: str = SLOT) -> bool:
    """Whether a client, Debezium, is reading from the slot at this moment."""
    with connect(settings, CDC, autocommit=True) as conn:
        return _exists(
            conn, "SELECT EXISTS (SELECT FROM pg_replication_slots WHERE slot_name = %s AND active)", slot
        )


def insert_platform_accounts(settings: SourceSettings) -> None:
    """Insert the twelve platform accounts. The SQL leaves an existing account alone."""
    with connect(settings, APP) as conn:
        run_sql_file(conn, "006_platform_accounts.sql")


def _slot_exists(conn: psycopg.Connection, slot: str) -> bool:
    # A slot belongs to one database. One with the same name in another database, or one made
    # for another plugin, is of no use to Debezium here.
    return _exists(
        conn,
        "SELECT EXISTS (SELECT FROM pg_replication_slots "
        "WHERE slot_name = %s AND database = current_database() AND plugin = 'pgoutput')",
        slot,
    )


def _exists(conn: psycopg.Connection, query: str, *params: str) -> bool:
    row = conn.execute(query.encode(), params or None).fetchone()
    assert row is not None
    return bool(row[0])
