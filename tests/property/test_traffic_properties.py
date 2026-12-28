"""Milestone 1: "a property test shows that random seeder traffic leaves every entry
balanced, no merchant account below zero and every cached balance equal to its lines"."""

from __future__ import annotations

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from source.connection import APP, connect
from source.seeder.traffic import plan_traffic, run_traffic
from tests import ledger_checks
from tests.support import SourceDatabases


@settings(
    max_examples=25,
    # Each example creates a database and runs real transactions; there is no meaningful deadline.
    deadline=None,
    # `databases` is the session's Postgres server, not state that must be reset per example:
    # every example makes its own fresh database in it.
    suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow],
)
@given(
    seed=st.integers(min_value=0, max_value=2**32 - 1),
    connections=st.integers(min_value=1, max_value=6),
    operations_per_connection=st.integers(min_value=1, max_value=40),
    # Few merchants, so that connections meet on the same accounts.
    merchants=st.integers(min_value=1, max_value=4),
)
def test_random_traffic_keeps_the_ledger_rules(
    databases: SourceDatabases, seed: int, connections: int, operations_per_connection: int, merchants: int
) -> None:
    source = databases.new()
    plan = plan_traffic(
        seed,
        connections=connections,
        operations_per_connection=operations_per_connection,
        merchants=merchants,
    )

    report = run_traffic(source, plan)

    with connect(source, APP) as conn:
        assert ledger_checks.rows(conn, ledger_checks.UNBALANCED_ENTRIES) == []
        assert ledger_checks.rows(conn, ledger_checks.ACCOUNTS_BELOW_ZERO) == []
        assert ledger_checks.rows(conn, ledger_checks.CACHED_BALANCE_MISMATCHES) == []
        assert ledger_checks.rows(conn, ledger_checks.VERSION_MISMATCHES) == []
        entries = conn.execute("SELECT count(*) FROM journal_entries").fetchone()
        assert entries == (report.posted,)
