"""Which source transactions a resolution clears."""

from __future__ import annotations

from lake.applier.assembly import SourceTransaction
from lake.applier.quarantine import RESOLVED, Rejected, set_aside_resolved


def test_only_the_resolved_transactions_are_set_aside_and_the_order_stays() -> None:
    first, second, third = (SourceTransaction(tx, tx * 10, ()) for tx in (7, 5, 6))
    assert set_aside_resolved([first, second, third], {(5, 50): "a person said so"}) == (
        [first, third],
        [Rejected(second, RESOLVED, "a person said so")],
    )


def test_a_later_transaction_with_the_same_id_is_not_resolved() -> None:
    """Postgres gives out the same id again after 2^32 transactions."""
    later = SourceTransaction(5, 9_000, ())
    assert set_aside_resolved([later], {(5, 50): "the one before"}) == ([later], [])
