"""Milestone 2: "a property test shows that any reordering across topics and any repetition of a
recorded event stream gives the same silver rows".

Each example takes the recorded stream, delivers it in another order with some messages sent
again, and cuts the delivery into several runs. A run sees every row delivered so far and starts at
the cursor of the run before it, as `ledgerlake run` does.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from itertools import pairwise
from typing import Any

from hypothesis import event, given, settings
from hypothesis import strategies as st

from lake.applier.assembly import SourceTransaction, assemble
from lake.applier.silver_rows import silver_rows
from lake.topics import TOPICS, TRANSACTION_TOPIC
from tests.fixtures.recording import bronze_rows, messages

Row = dict[str, Any]

RECORDED = bronze_rows()
# (LSN of the END marker, transaction id)
COMMIT_ORDER = sorted((row["lsn"], row["source_tx_id"]) for row in RECORDED if row["op"] == "END")


# --- What silver must hold in the end. Read from the recorded messages directly, so that a mistake
# in the code under test cannot hide in its own reference.


def recorded_images(table: str) -> list[Row]:
    return [
        json.loads(message["value"])["after"]
        for message in messages()
        if message["topic"] == f"ledger.public.{table}"
    ]


ALL_ENTRIES = {image["id"]: image for image in recorded_images("journal_entries")}
ALL_LINES = {image["id"]: image for image in recorded_images("journal_lines")}
# `version` goes up by one with every change of an account, so the highest is the newest image. This
# uses neither LSNs nor commit order.
FINAL_ACCOUNTS = {
    image["id"]: image for image in sorted(recorded_images("accounts"), key=lambda image: image["version"])
}
LINES_OF_ENTRY: dict[str, set[int]] = defaultdict(set)
for _line in ALL_LINES.values():
    LINES_OF_ENTRY[_line["entry_id"]].add(_line["id"])


def as_recorded(row: Row) -> Row:
    """A silver row with its time written as Debezium writes it."""
    if "created_at" not in row:
        return row
    return row | {"created_at": row["created_at"].strftime("%Y-%m-%dT%H:%M:%S.%fZ")}


# --- How the stream is delivered: as numbers of messages in the recording, which keeps a failing
# example readable.


ANY_ORDER = st.permutations(range(len(RECORDED)))


@st.composite
def lagging_topics(draw: st.DrawFn) -> list[int]:
    """Each topic runs a number of source transactions behind. This is what really happens, and
    many transactions are complete at any moment."""
    lag = {topic: draw(st.integers(0, len(COMMIT_ORDER)), label=f"lag of {topic}") for topic in TOPICS}
    position = {source_tx_id: n for n, (_, source_tx_id) in enumerate(COMMIT_ORDER)}
    arrival = [position[row["source_tx_id"]] + lag[row["topic"]] for row in RECORDED]
    return sorted(range(len(RECORDED)), key=lambda number: arrival[number])


@st.composite
def interleaved_topics(draw: st.DrawFn) -> list[int]:
    """Any interleaving: the order inside a topic is kept, as Kafka keeps it."""
    turns = draw(st.permutations([row["topic"] for row in RECORDED]))
    queues = {
        topic: iter([number for number, row in enumerate(RECORDED) if row["topic"] == topic])
        for topic in TOPICS
    }
    return [next(queues[topic]) for topic in turns]


@st.composite
def shuffled_changes(draw: st.DrawFn) -> list[int]:
    """More than Kafka can do: any order at all, except that the markers keep theirs. That order is
    the one thing a run relies on (ADR-0007)."""
    order = draw(ANY_ORDER)
    markers = iter(sorted(number for number in order if RECORDED[number]["topic"] == TRANSACTION_TOPIC))
    return [next(markers) if RECORDED[number]["topic"] == TRANSACTION_TOPIC else number for number in order]


@st.composite
def with_repeats(draw: st.DrawFn, orders: st.SearchStrategy[list[int]]) -> list[int]:
    delivered = list(draw(orders))
    # Debezium sends a stretch of the stream again after a restart; here at any later position.
    for _ in range(draw(st.integers(0, 6), label="stretches sent again")):
        start = draw(st.integers(0, len(delivered) - 1))
        stop = draw(st.integers(start + 1, min(start + 40, len(delivered))))
        position = draw(st.integers(stop, len(delivered)))
        delivered[position:position] = delivered[start:stop]
    return delivered


def bronze(delivered: list[int]) -> list[Row]:
    """The rows in bronze. Kafka numbers what it is sent, so a message sent again is a new row with
    the next offset of its topic."""
    next_offset: Counter[str] = Counter()
    rows = []
    for number in delivered:
        topic = RECORDED[number]["topic"]
        rows.append(RECORDED[number] | {"offset": next_offset[topic]})
        next_offset[topic] += 1
    return rows


# --- Silver, kept the way the applier keeps it.


@dataclass
class Silver:
    accounts: dict[int, Row] = field(default_factory=dict)
    entries: list[Row] = field(default_factory=list)
    lines: list[Row] = field(default_factory=list)

    def apply(self, transactions: list[SourceTransaction]) -> None:
        rows = silver_rows(transactions)
        # PyIceberg's upsert rejects two rows with one key.
        assert len({account["id"] for account in rows.accounts}) == len(rows.accounts)
        self.accounts |= {account["id"]: account for account in rows.accounts}
        self.entries += rows.entries
        self.lines += rows.lines


def assert_nothing_partial(silver: Silver) -> None:
    """Every published entry is whole, and every account agrees with the published lines."""
    lines_of_entry: dict[str, list[Row]] = defaultdict(list)
    signed: dict[str, int] = defaultdict(int)
    moved: dict[tuple[int, str], int] = defaultdict(int)
    for line in silver.lines:
        lines_of_entry[line["entry_id"]].append(line)
        signed[line["entry_id"]] += line["amount_minor"] if line["side"] == "DEBIT" else -line["amount_minor"]
        moved[line["account_id"], line["side"]] += line["amount_minor"]

    entry_ids = [entry["id"] for entry in silver.entries]
    assert sorted(entry_ids) == sorted(lines_of_entry), "an entry twice, or an entry or its lines missing"
    for entry_id, lines in lines_of_entry.items():
        assert sorted(line["id"] for line in lines) == sorted(LINES_OF_ENTRY[entry_id])
        assert signed[entry_id] == 0

    assert {account_id for account_id, _ in moved} <= silver.accounts.keys()
    for account in silver.accounts.values():
        other_side = "CREDIT" if account["normal_side"] == "DEBIT" else "DEBIT"
        balance = moved[account["id"], account["normal_side"]] - moved[account["id"], other_side]
        assert account["balance_minor"] == balance


def run_and_check(delivered: list[int], cuts: list[int]) -> None:
    """One run at each cut and one at the end, then compare silver with the recording."""
    rows = bronze(delivered)
    silver = Silver()
    cursor = 0
    runs_that_applied = 0
    for cut in [*sorted(cuts), len(rows)]:
        transactions = assemble(rows[:cut], cursor)
        silver.apply(transactions)
        assert_nothing_partial(silver)
        ends = {row["lsn"] for row in rows[:cut] if row["op"] == "END" and row["lsn"] > cursor}
        if len(ends) > len(transactions):
            event("a run left a transaction waiting although its END marker was there")
        if transactions:
            cursor = transactions[-1].end_lsn
            runs_that_applied += 1

    assert sorted(map(as_recorded, silver.entries), key=by_id) == sorted(ALL_ENTRIES.values(), key=by_id)
    assert sorted(silver.lines, key=by_id) == sorted(ALL_LINES.values(), key=by_id)
    assert {key: as_recorded(row) for key, row in silver.accounts.items()} == FINAL_ACCOUNTS
    assert cursor == COMMIT_ORDER[-1][0]

    event(f"runs that applied something: {min(runs_that_applied, 3)}{'+' if runs_that_applied > 2 else ''}")
    event("messages sent again" if len(rows) > len(RECORDED) else "no message sent again")


def by_id(row: Row) -> Any:
    return row["id"]


# Each example is a few passes over some 300 rows. The time varies too much between machines for a
# deadline per example.
@settings(max_examples=1000, deadline=None)
@given(
    delivered=with_repeats(st.one_of(lagging_topics(), interleaved_topics(), shuffled_changes())),
    # Beyond the recording, so that a run can also start among messages that were sent again.
    cuts=st.lists(st.integers(0, len(RECORDED) + 100), max_size=6),
)
def test_any_reordering_and_repetition_gives_the_same_silver_rows(
    delivered: list[int], cuts: list[int]
) -> None:
    run_and_check(delivered, cuts)


@settings(max_examples=200, deadline=None)
@given(delivered=with_repeats(ANY_ORDER))
def test_one_run_over_the_whole_stream_needs_no_order_at_all(delivered: list[int]) -> None:
    """The markers are shuffled too. One run that sees all of them still finds the commit order."""
    run_and_check(delivered, cuts=[])


def test_the_recording_has_the_cases_this_test_needs() -> None:
    """Without overlapping transactions the property would hold for weaker code too."""
    assert len(COMMIT_ORDER) == 37
    assert [tx for _, tx in COMMIT_ORDER] != sorted(tx for _, tx in COMMIT_ORDER)

    lsns: dict[int, list[int]] = defaultdict(list)
    for row in RECORDED:
        if row["source_table"] != "_transaction":
            lsns[row["source_tx_id"]].append(row["lsn"])
    # Transactions that wrote something before the one ahead of them had committed.
    overlapping = [
        tx for (previous_end, _), (_, tx) in pairwise(COMMIT_ORDER) if min(lsns[tx]) < previous_end
    ]
    assert len(overlapping) >= 10
