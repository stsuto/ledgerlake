"""Milestone 1: "the seeder writes all four entry types from several connections without a
deadlock or a negative available balance"."""

from __future__ import annotations

import pytest

from source.connection import APP, SourceSettings, connect
from source.seeder.posting import Outcome
from source.seeder.traffic import DEFAULT_CONNECTIONS, plan_traffic, run_traffic
from tests.ledger_checks import assert_ledger_is_sound
from tests.source.sql_helpers import count

ENTRY_TYPES = ("CAPTURE", "SETTLEMENT", "PAYOUT", "REVERSAL")


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_four_connections_write_all_four_entry_types(source: SourceSettings, seed: int) -> None:
    # Three merchants for four connections: the connections meet on the same accounts all the
    # time. A deadlock or an overdraw is an exception on a connection, and run_traffic raises it.
    plan = plan_traffic(seed, connections=4, operations_per_connection=150, merchants=3)

    report = run_traffic(source, plan)

    assert len(report.posted_per_connection) == 4
    assert all(posted > 0 for posted in report.posted_per_connection)
    for entry_type in ENTRY_TYPES:
        assert report.count(entry_type, Outcome.POSTED) > 0
    assert sum(report.outcomes.values()) == 600

    with connect(source, APP) as conn:
        by_type: dict[str, int] = dict(
            conn.execute("SELECT entry_type, count(*) FROM journal_entries GROUP BY 1").fetchall()
        )
        assert by_type == {entry_type: report.count(entry_type, Outcome.POSTED) for entry_type in ENTRY_TYPES}
        assert_ledger_is_sound(conn)
        # The balance check was needed, not just present: some payouts were refused.
        assert report.count("PAYOUT", Outcome.INSUFFICIENT_FUNDS) > 0


def test_the_default_is_four_connections() -> None:
    assert DEFAULT_CONNECTIONS == 4
    assert len(plan_traffic(1, operations_per_connection=1, merchants=1)) == 4


def test_running_the_same_plan_again_posts_nothing_twice(source: SourceSettings) -> None:
    plan = plan_traffic(11, connections=4, operations_per_connection=40, merchants=3)
    first = run_traffic(source, plan)
    with connect(source, APP) as conn:
        assert count(conn, "journal_entries") == first.posted

    # Every entry id and business key is the same as before.
    second = run_traffic(source, plan)

    # A capture or a settlement is never refused for lack of money, so all of them were posted
    # the first time and every one of them now stops at the unique key.
    for entry_type in ("CAPTURE", "SETTLEMENT"):
        assert second.count(entry_type, Outcome.POSTED) == 0
        assert second.count(entry_type, Outcome.DUPLICATE) == first.count(entry_type, Outcome.POSTED)
    # A payout or a reversal that was skipped the first time may be posted now. Whatever
    # happened, no business key is in the journal twice and the ledger rules hold.
    with connect(source, APP) as conn:
        keys = conn.execute("SELECT count(*), count(DISTINCT business_key) FROM journal_entries").fetchone()
        assert keys == (first.posted + second.posted, first.posted + second.posted)
        assert_ledger_is_sound(conn)


def test_an_error_on_one_connection_is_raised(source: SourceSettings) -> None:
    # A plan made for a database that has no platform accounts in this currency.
    plan = plan_traffic(1, connections=2, operations_per_connection=3, merchants=1)
    broken = [
        [op.__class__(op.kind, op.entry_id, "GBP", op.merchant_id, op.amount_minor) for op in ops]
        for ops in plan
    ]
    with pytest.raises(KeyError):
        run_traffic(source, broken)
