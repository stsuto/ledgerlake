"""Milestone 1: "the roles and the schema apply to a fresh Postgres"."""

from __future__ import annotations

import pytest

from source.connection import APP, CDC, LEDGER_ROLES, OWNER, RUN, SourceSettings, connect
from source.schema import setup
from tests.support import SUPERUSER, SourceDatabases

CAPTURED_TABLES = ["accounts", "journal_entries", "journal_lines", "source_checkpoints"]


def test_every_table_exists_and_belongs_to_the_owner(source: SourceSettings) -> None:
    with connect(source, SUPERUSER) as conn:
        owners: dict[str, str] = dict(
            conn.execute("SELECT tablename, tableowner FROM pg_tables WHERE schemaname = 'public'").fetchall()
        )
    assert owners == dict.fromkeys(CAPTURED_TABLES, OWNER)


def test_roles_have_the_attributes_the_spec_gives_them(source: SourceSettings) -> None:
    with connect(source, SUPERUSER) as conn:
        rows = conn.execute(
            "SELECT rolname, rolsuper, rolcreaterole, rolcreatedb, rolreplication, rolcanlogin "
            "FROM pg_roles WHERE rolname = ANY(%s)",
            (list(LEDGER_ROLES),),
        ).fetchall()
    attributes = {row[0]: row[1:] for row in rows}
    # (superuser, createrole, createdb, replication, login). Only Debezium's role may replicate.
    assert attributes == {
        OWNER: (False, False, False, False, True),
        APP: (False, False, False, False, True),
        RUN: (False, False, False, False, True),
        CDC: (False, False, False, True, True),
    }


@pytest.mark.parametrize("role", LEDGER_ROLES)
def test_every_role_can_log_in_with_its_password(source: SourceSettings, role: str) -> None:
    with connect(source, role) as conn:
        assert conn.execute("SELECT current_user").fetchone() == (role,)


def test_captured_tables_send_full_row_images(source: SourceSettings) -> None:
    with connect(source, SUPERUSER) as conn:
        identities: dict[str, str] = dict(
            conn.execute(
                "SELECT relname, relreplident FROM pg_class "
                "WHERE relnamespace = 'public'::regnamespace AND relkind = 'r'"
            ).fetchall()
        )
    # 'f' is REPLICA IDENTITY FULL.
    assert identities == dict.fromkeys(CAPTURED_TABLES, "f")


def test_the_publication_names_exactly_the_four_captured_tables(source: SourceSettings) -> None:
    with connect(source, SUPERUSER) as conn:
        tables = conn.execute(
            "SELECT tablename FROM pg_publication_tables WHERE pubname = 'ledgerlake' ORDER BY tablename"
        ).fetchall()
        all_tables = conn.execute("SELECT puballtables FROM pg_publication").fetchall()
    assert [row[0] for row in tables] == CAPTURED_TABLES
    assert all_tables == [(False,)]


def test_the_twelve_platform_accounts(source: SourceSettings) -> None:
    with connect(source, APP) as conn:
        rows = conn.execute(
            "SELECT code, currency, normal_side, allow_negative, merchant_id, "
            "balance_minor, held_minor, version FROM accounts ORDER BY code, currency"
        ).fetchall()
    sides = {
        "BANK_CASH": "DEBIT",
        "FEE_REVENUE": "CREDIT",
        "PROCESSOR_RECEIVABLE": "DEBIT",
        "SUSPENSE": "CREDIT",
    }
    assert rows == [
        (code, currency, side, True, None, 0, 0, 0)
        for code, side in sorted(sides.items())
        for currency in ("EUR", "JPY", "USD")
    ]


def test_every_setup_step_can_run_a_second_time(source: SourceSettings) -> None:
    # `dev up` skips a step whose result already exists, so it can be run again after a stop.
    setup.create_roles(source)
    setup.apply_schema(source)
    setup.create_publication(source)
    setup.insert_platform_accounts(source)
    with connect(source, APP) as conn:
        assert conn.execute("SELECT count(*) FROM accounts").fetchone() == (12,)


def test_a_database_without_the_schema_has_no_tables(databases: SourceDatabases) -> None:
    # Guards the tests above: the fixture's database is empty until apply_schema runs.
    empty = databases.new_empty()
    with connect(empty, SUPERUSER) as conn:
        assert conn.execute("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'").fetchone() == (0,)
    setup.apply_schema(empty)
    with connect(empty, SUPERUSER) as conn:
        assert conn.execute("SELECT count(*) FROM pg_tables WHERE schemaname = 'public'").fetchone() == (4,)
