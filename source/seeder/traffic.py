"""Traffic: a plan of operations made from a random seed, run from several connections at once.

The plan is a pure function of the seed, so a run of traffic can be repeated. What the
database makes of it is not fixed: the connections interleave differently on every run, so
a payout that finds enough money in one run may be skipped in the next. Interleaved source
transactions are the point; they are what tests assembly, commit order and the checkpoint.
"""

from __future__ import annotations

import random
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

import psycopg

from source.connection import APP, SourceSettings, connect
from source.seeder import entries
from source.seeder.entries import CAPTURE, PAYOUT, REVERSAL, SETTLEMENT, PlatformAccounts
from source.seeder.posting import (
    Outcome,
    load_platform_accounts,
    open_merchant_account,
    post_entry,
    post_reversal,
)

CURRENCIES = ("EUR", "USD", "JPY")
DEFAULT_CONNECTIONS = 4

# How often each kind of operation is planned, out of 100.
WEIGHTS = {CAPTURE: 50, SETTLEMENT: 15, PAYOUT: 20, REVERSAL: 15}
# Ranges of amounts in minor units. Payouts are often larger than what the merchant has, so
# that the balance check of the write protocol is exercised and not only passed.
AMOUNT_RANGES = {CAPTURE: (100, 50_000), SETTLEMENT: (100, 200_000), PAYOUT: (100, 40_000)}


@dataclass(frozen=True)
class Operation:
    kind: str
    entry_id: uuid.UUID
    currency: str
    # For CAPTURE and PAYOUT.
    merchant_id: uuid.UUID | None = None
    # For CAPTURE, SETTLEMENT and PAYOUT.
    amount_minor: int = 0
    # For REVERSAL: the entry to reverse.
    reverses_entry_id: uuid.UUID | None = None


@dataclass(frozen=True)
class TrafficReport:
    # (operation kind, outcome) to how many times it happened, over all connections.
    outcomes: Counter[tuple[str, Outcome]]
    # Entries posted by each connection, in plan order of the connections.
    posted_per_connection: tuple[int, ...]

    def count(self, kind: str, outcome: Outcome) -> int:
        return self.outcomes[(kind, outcome)]

    @property
    def posted(self) -> int:
        return sum(self.posted_per_connection)


def plan_traffic(
    seed: int, *, connections: int = DEFAULT_CONNECTIONS, operations_per_connection: int, merchants: int
) -> list[list[Operation]]:
    """One list of operations per connection. The same arguments always give the same plan."""
    rng = random.Random(seed)
    merchant_ids = [_uuid(rng) for _ in range(merchants)]
    plan: list[list[Operation]] = [[] for _ in range(connections)]
    # Entries that a reversal may name: every planned entry that is not itself a reversal.
    # A reversal can name an entry of another connection, and two reversals can name the same
    # entry. Both are wanted: they are the cases the unique business key exists for.
    reversible: list[Operation] = []

    for _ in range(operations_per_connection):
        for operations in plan:
            kind = rng.choices(list(WEIGHTS), weights=list(WEIGHTS.values()))[0]
            if kind == REVERSAL and not reversible:
                kind = CAPTURE
            if kind == REVERSAL:
                original = rng.choice(reversible)
                operation = Operation(
                    REVERSAL, _uuid(rng), original.currency, reverses_entry_id=original.entry_id
                )
            else:
                operation = Operation(
                    kind,
                    _uuid(rng),
                    rng.choice(CURRENCIES),
                    merchant_id=None if kind == SETTLEMENT else rng.choice(merchant_ids),
                    amount_minor=rng.randint(*AMOUNT_RANGES[kind]),
                )
                reversible.append(operation)
            operations.append(operation)
    return plan


def run_traffic(settings: SourceSettings, plan: list[list[Operation]]) -> TrafficReport:
    """Run each list of the plan on its own connection, all at the same time, as ledger_app.

    An error on any connection, a deadlock included, is raised here after the others finish.
    """
    connections = [connect(settings, APP) for _ in plan]
    try:
        with ThreadPoolExecutor(max_workers=max(1, len(plan))) as pool:
            futures = [
                pool.submit(_run_operations, conn, operations)
                for conn, operations in zip(connections, plan, strict=True)
            ]
            per_connection = [future.result() for future in futures]
    finally:
        for conn in connections:
            conn.close()
    return TrafficReport(
        outcomes=sum(per_connection, Counter()),
        posted_per_connection=tuple(
            sum(n for (_, outcome), n in counts.items() if outcome is Outcome.POSTED)
            for counts in per_connection
        ),
    )


def _run_operations(conn: psycopg.Connection, operations: list[Operation]) -> Counter[tuple[str, Outcome]]:
    platform = load_platform_accounts(conn)
    # Merchant accounts this connection has already opened or looked up.
    merchant_accounts: dict[tuple[uuid.UUID, str], int] = {}
    outcomes: Counter[tuple[str, Outcome]] = Counter()
    for operation in operations:
        outcomes[(operation.kind, _run_operation(conn, operation, platform, merchant_accounts))] += 1
    return outcomes


def _run_operation(
    conn: psycopg.Connection,
    operation: Operation,
    platform: dict[str, PlatformAccounts],
    merchant_accounts: dict[tuple[uuid.UUID, str], int],
) -> Outcome:
    accounts = platform[operation.currency]
    if operation.kind == REVERSAL:
        assert operation.reverses_entry_id is not None
        return post_reversal(conn, operation.entry_id, operation.reverses_entry_id)
    if operation.kind == SETTLEMENT:
        return post_entry(conn, entries.settlement(operation.entry_id, accounts, operation.amount_minor))

    assert operation.merchant_id is not None
    key = (operation.merchant_id, operation.currency)
    if key not in merchant_accounts:
        # In its own transaction, before the first entry that uses the account.
        merchant_accounts[key] = open_merchant_account(conn, operation.merchant_id, operation.currency)
    build = entries.capture if operation.kind == CAPTURE else entries.payout
    return post_entry(
        conn, build(operation.entry_id, accounts, merchant_accounts[key], operation.amount_minor)
    )


def _uuid(rng: random.Random) -> uuid.UUID:
    """A version 4 UUID taken from the seeded generator, so that the plan is repeatable."""
    return uuid.UUID(int=rng.getrandbits(128), version=4)
