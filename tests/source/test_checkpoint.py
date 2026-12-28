"""The checkpoint against a real Postgres: what it waits for, what it reads, and the source schema
check (C5) inside it."""

from __future__ import annotations

import uuid
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from typing import Any, cast

import psycopg
import pytest
from testcontainers.core.container import DockerContainer

from lake.applier.checkpoint import Checkpoint, SchemaMismatch, Totals, take_checkpoint
from source.connection import APP, OWNER, RUN, SourceSettings, connect
from source.seeder import entries
from source.seeder.posting import (
    Outcome,
    load_platform_accounts,
    open_merchant_account,
    post_entry,
    write_entry,
)
from source.seeder.traffic import plan_traffic, run_traffic
from tests.source.concurrency import wait_until_blocked
from tests.source.sql_helpers import count, insert_entry, platform_account
from tests.support import POSTGRES_IMAGE, SUPERUSER, SourceDatabases


@pytest.fixture
def run_conn(source: SourceSettings) -> Iterator[psycopg.Connection]:
    with connect(source, RUN, autocommit=True) as conn:
        yield conn


@pytest.fixture
def writer(source: SourceSettings) -> Iterator[psycopg.Connection]:
    with connect(source, APP) as conn:
        yield conn


@pytest.fixture
def observer(source: SourceSettings) -> Iterator[psycopg.Connection]:
    with connect(source, SUPERUSER, autocommit=True) as conn:
        yield conn


def recomputed(conn: psycopg.Connection) -> tuple[int, dict[str, Totals], dict[int, int]]:
    """The checkpoint's numbers in another way: the balances from the lines, not from the cache."""
    totals = {
        currency: Totals(int(debits), int(credits_))
        for currency, debits, credits_ in conn.execute(
            "SELECT e.currency, sum(CASE l.side WHEN 'DEBIT' THEN l.amount_minor ELSE 0 END), "
            "sum(CASE l.side WHEN 'CREDIT' THEN l.amount_minor ELSE 0 END) "
            "FROM journal_lines l JOIN journal_entries e ON e.id = l.entry_id GROUP BY e.currency"
        )
    }
    balances = {
        account_id: int(balance)
        for account_id, balance in conn.execute(
            "SELECT a.id, coalesce(sum(CASE WHEN l.side = a.normal_side THEN l.amount_minor "
            "ELSE -l.amount_minor END), 0) "
            "FROM accounts a LEFT JOIN journal_lines l ON l.account_id = a.id GROUP BY a.id"
        )
    }
    return count(conn, "journal_lines"), totals, balances


def test_a_checkpoint_holds_the_ledgers_numbers_and_is_one_row(
    source: SourceSettings, run_conn: psycopg.Connection
) -> None:
    run_traffic(source, plan_traffic(1, operations_per_connection=10, merchants=2))

    checkpoint = take_checkpoint(run_conn)

    assert checkpoint.line_count > 0
    assert (checkpoint.line_count, checkpoint.totals, checkpoint.balances) == recomputed(run_conn)
    # The row says the same, and it was written by the source transaction the run will wait for.
    rows = run_conn.execute(
        "SELECT id::text, xmin::text::bigint, line_count, totals, balances FROM source_checkpoints"
    ).fetchall()
    assert rows == [
        (
            checkpoint.id,
            checkpoint.source_tx_id,
            checkpoint.line_count,
            {currency: total._asdict() for currency, total in checkpoint.totals.items()},
            {str(account_id): balance for account_id, balance in checkpoint.balances.items()},
        )
    ]


def test_a_checkpoint_of_an_empty_journal(run_conn: psycopg.Connection) -> None:
    checkpoint = take_checkpoint(run_conn)
    assert (checkpoint.line_count, checkpoint.totals) == (0, {})
    assert set(checkpoint.balances.values()) == {0}
    assert len(checkpoint.balances) == 12


def test_totals_that_do_not_fit_in_64_bits(source: SourceSettings, run_conn: psycopg.Connection) -> None:
    big = 2**63 - 1
    with connect(source, APP) as conn:
        cash, fees = platform_account(conn, "BANK_CASH"), platform_account(conn, "FEE_REVENUE")
        insert_entry(
            conn, [(cash, "DEBIT", big), (cash, "DEBIT", big), (fees, "CREDIT", big), (fees, "CREDIT", big)]
        )
    checkpoint = take_checkpoint(run_conn)
    assert checkpoint.totals == {"EUR": Totals(2 * big, 2 * big)}
    row = run_conn.execute("SELECT totals FROM source_checkpoints").fetchone()
    assert row == ({"EUR": {"debits": 2 * big, "credits": 2 * big}},)


def test_a_checkpoint_waits_for_a_writer_and_then_includes_its_rows(
    writer: psycopg.Connection, run_conn: psycopg.Connection, observer: psycopg.Connection
) -> None:
    """Without the table locks the checkpoint would be written between this writer's rows and its
    commit. The entry would then come after the checkpoint in commit order, or, if it committed
    between two of the checkpoint's reads, be in some of its numbers and not in others."""
    eur = load_platform_accounts(writer)["EUR"]
    merchant = open_merchant_account(writer, uuid.uuid4(), "EUR")
    # Steps 1 to 5 of the write protocol, without the commit.
    assert write_entry(writer, entries.capture(uuid.uuid4(), eur, merchant, 10_000)) is Outcome.POSTED

    with ThreadPoolExecutor(max_workers=1) as pool:
        waiting = pool.submit(take_checkpoint, run_conn)
        wait_until_blocked(observer, run_conn.info.backend_pid)
        assert count(observer, "source_checkpoints") == 0
        writer.commit()
        checkpoint = waiting.result(timeout=30)

    assert checkpoint.line_count == 3
    assert checkpoint.totals == {"EUR": Totals(10_000, 10_000)}
    assert checkpoint.balances[eur.processor_receivable] == 10_000
    assert checkpoint.balances[merchant] == 9_710


def test_a_writer_waits_for_an_open_checkpoint(
    writer: psycopg.Connection, run_conn: psycopg.Connection, observer: psycopg.Connection
) -> None:
    eur = load_platform_accounts(writer)["EUR"]
    with ThreadPoolExecutor(max_workers=1) as pool:
        # The outer transaction keeps the checkpoint's locks until the test lets go.
        with run_conn.transaction():
            checkpoint = take_checkpoint(run_conn)
            waiting = pool.submit(post_entry, writer, entries.settlement(uuid.uuid4(), eur, 500))
            wait_until_blocked(observer, writer.info.backend_pid)
            assert recomputed(run_conn)[0] == checkpoint.line_count == 0
        assert waiting.result(timeout=30) is Outcome.POSTED


def test_checkpoints_during_traffic_are_consistent_and_never_deadlock(
    source: SourceSettings, run_conn: psycopg.Connection
) -> None:
    checkpoints: list[Checkpoint] = []
    plan = plan_traffic(2, operations_per_connection=60, merchants=3)
    with ThreadPoolExecutor(max_workers=1) as pool:
        traffic = pool.submit(run_traffic, source, plan)
        while not traffic.done():
            # The outer transaction keeps the locks, so the same moment can be read again.
            with run_conn.transaction():
                checkpoint = take_checkpoint(run_conn)
                assert (checkpoint.line_count, checkpoint.totals, checkpoint.balances) == recomputed(run_conn)
            assert all(total.debits == total.credits for total in checkpoint.totals.values())
            checkpoints.append(checkpoint)
        assert traffic.result().posted > 0  # raises if a writer was the victim of a deadlock

    # The checkpoints really were taken while entries were being written.
    assert len({checkpoint.line_count for checkpoint in checkpoints}) > 2


# --- C5 -------------------------------------------------------------------------------------------


def alter(source: SourceSettings, statement: str) -> None:
    with connect(source, OWNER) as conn:
        conn.execute(statement.encode())


@pytest.mark.parametrize("table", ["accounts", "journal_entries", "journal_lines", "source_checkpoints"])
def test_a_new_nullable_column_passes(
    source: SourceSettings, run_conn: psycopg.Connection, table: str
) -> None:
    alter(source, f"ALTER TABLE {table} ADD COLUMN memo text")
    take_checkpoint(run_conn)
    assert count(run_conn, "source_checkpoints") == 1


def column(table: str, name: str, expected: str | None, found: str | None) -> dict[str, Any]:
    return {"table_name": table, "column_name": name, "expected": expected, "found": found}


@pytest.mark.parametrize(
    ("statement", "offending"),
    [
        (
            "ALTER TABLE journal_lines ADD COLUMN memo text NOT NULL DEFAULT ''",
            column("journal_lines", "memo", None, "text NOT NULL"),
        ),
        (
            "ALTER TABLE journal_lines ALTER COLUMN amount_minor TYPE numeric",
            column("journal_lines", "amount_minor", "bigint NOT NULL", "numeric NOT NULL"),
        ),
        (
            "ALTER TABLE accounts DROP COLUMN version",
            column("accounts", "version", "bigint NOT NULL", None),
        ),
        (
            "ALTER TABLE accounts RENAME COLUMN merchant_id TO owner_id",
            column("accounts", "merchant_id", "uuid", None),
        ),
        (
            "ALTER TABLE journal_entries ALTER COLUMN metadata DROP NOT NULL",
            column("journal_entries", "metadata", "jsonb NOT NULL", "jsonb"),
        ),
        (
            "ALTER TABLE journal_entries ALTER COLUMN reverses_entry_id SET NOT NULL",
            column("journal_entries", "reverses_entry_id", "uuid", "uuid NOT NULL"),
        ),
        (
            "ALTER TABLE source_checkpoints ALTER COLUMN totals TYPE json",
            column("source_checkpoints", "totals", "jsonb NOT NULL", "json NOT NULL"),
        ),
    ],
    ids=["new not null", "type", "dropped", "renamed", "now nullable", "now not null", "checkpoint table"],
)
def test_any_other_schema_change_fails_and_leaves_no_checkpoint(
    source: SourceSettings, run_conn: psycopg.Connection, statement: str, offending: dict[str, Any]
) -> None:
    alter(source, statement)
    with pytest.raises(SchemaMismatch) as raised:
        take_checkpoint(run_conn)
    assert raised.value.offending == [offending]
    assert count(run_conn, "source_checkpoints") == 0
    # The locks are gone with the transaction, so the writers are not held up.
    held = "SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND mode = 'ShareLock'"
    assert run_conn.execute(held).fetchone() == (0,)


def test_a_ledger_table_that_is_gone_fails_c5_although_it_cannot_be_locked(
    source: SourceSettings, run_conn: psycopg.Connection
) -> None:
    with connect(source, OWNER) as conn:
        conn.execute("ALTER TABLE journal_lines RENAME TO lines")
    with pytest.raises(SchemaMismatch) as mismatch:
        take_checkpoint(run_conn)
    assert {row["table_name"] for row in mismatch.value.offending} == {"journal_lines"}
    assert all(row["found"] is None for row in mismatch.value.offending)
    assert len(mismatch.value.offending) == 6


@pytest.fixture
def source_past_32_bits() -> Iterator[SourceSettings]:
    """A source whose transaction counter has passed 2^32, as after years of traffic."""
    server = "/usr/lib/postgresql/18/bin"
    container = DockerContainer(POSTGRES_IMAGE).with_command("sleep infinity")
    cast(dict[str, Any], container.ports)["5432/tcp"] = ("127.0.0.1",)
    with container:
        script = (
            f"{server}/initdb -D /tmp/data --auth=trust && "
            "echo 'host all all all trust' >> /tmp/data/pg_hba.conf && "
            f"{server}/pg_resetwal --epoch=1 -D /tmp/data && "
            f"{server}/pg_ctl -D /tmp/data -o '-c wal_level=logical -c listen_addresses=*' "
            "-l /tmp/log -w start"
        )
        result = container.exec(["su", "postgres", "-c", script])
        assert result.exit_code == 0, result.output
        yield SourceDatabases("127.0.0.1", int(container.get_exposed_port(5432))).new()


def test_a_checkpoint_has_the_transaction_id_that_change_capture_sends(
    source_past_32_bits: SourceSettings,
) -> None:
    with connect(source_past_32_bits, RUN, autocommit=True) as conn:
        checkpoint = take_checkpoint(conn)
        # A row's xmin has 32 bits, like the id in the replication stream.
        row = conn.execute(
            "SELECT xmin::text::bigint, pg_snapshot_xmax(pg_current_snapshot())::text::bigint "
            "FROM source_checkpoints"
        ).fetchone()
    assert row is not None
    assert row[1] > 2**32
    assert checkpoint.source_tx_id == row[0]
