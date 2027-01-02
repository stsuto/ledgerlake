"""Assembly on small hand-made bronze rows, one rule per test.

A transaction is named by its id; `end(10, 100, 2)` is "transaction 10 committed at LSN 100 with
two events".
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from lake.applier.assembly import ReusedTransactionId, SourceTransaction, assemble

Row = dict[str, Any]


def change(
    tx: int, lsn: int, key: int | None = 1, *, table: str = "journal_lines", op: str = "c", offset: int = 0
) -> Row:
    return {
        "source_table": table,
        "op": op,
        "lsn": lsn,
        "source_tx_id": tx,
        "topic": f"ledger.public.{table}",
        "partition": 0,
        "offset": offset,
        "key": None if key is None else json.dumps({"id": key}),
        "before": None,
        "after": None if key is None else json.dumps({"id": key}),
    }


def marker(status: str, tx: int, lsn: int, event_count: int | None, offset: int = 0) -> Row:
    return {
        "source_table": "_transaction",
        "op": status,
        "lsn": lsn,
        "source_tx_id": tx,
        "topic": "ledger.transaction",
        "partition": 0,
        "offset": offset,
        "key": json.dumps({"id": f"{tx}:{lsn}"}),
        "before": None,
        "after": json.dumps({"status": status, "id": f"{tx}:{lsn}", "event_count": event_count}),
    }


def begin(tx: int, lsn: int) -> Row:
    return marker("BEGIN", tx, lsn, None)


def end(tx: int, lsn: int, event_count: int, offset: int = 0) -> Row:
    return marker("END", tx, lsn, event_count, offset)


def ids(transactions: list[SourceTransaction]) -> list[int]:
    return [transaction.source_tx_id for transaction in transactions]


def test_a_transaction_carries_its_events_and_the_next_cursor() -> None:
    update = change(10, 91, 7, table="accounts", op="u") | {
        "before": '{"id":7,"version":0}',
        "after": '{"id":7,"version":1}',
    }

    [transaction] = assemble([begin(10, 90), change(10, 90, 1), update, end(10, 100, 2)], cursor=0)

    assert (transaction.source_tx_id, transaction.end_lsn) == (10, 100)
    line, account = transaction.events
    assert (line.source_table, line.op, line.lsn, line.source_tx_id) == ("journal_lines", "c", 90, 10)
    assert (line.key, line.before, line.after) == ('{"id": 1}', None, {"id": 1})
    assert (account.op, account.before, account.after) == (
        "u",
        {"id": 7, "version": 0},
        {"id": 7, "version": 1},
    )


def test_nothing_in_bronze_gives_nothing() -> None:
    assert assemble([], cursor=0) == []


def test_a_transaction_without_its_end_marker_waits() -> None:
    assert assemble([begin(10, 90), change(10, 90)], cursor=0) == []


def test_an_incomplete_transaction_blocks_the_complete_ones_after_it() -> None:
    rows = [
        *(change(10, 90), end(10, 100, 1)),
        *(change(11, 110), end(11, 120, 2)),  # one of its two events has not arrived
        *(change(12, 130), end(12, 140, 1)),
    ]
    assert ids(assemble(rows, cursor=0)) == [10]

    late = change(11, 111, 2)
    assert ids(assemble([*rows, late], cursor=0)) == [10, 11, 12]


def test_the_marker_may_arrive_before_its_events() -> None:
    assert ids(assemble([end(10, 100, 2), change(10, 91, 2), change(10, 90, 1)], cursor=0)) == [10]


def test_events_come_in_lsn_order_whatever_the_arrival() -> None:
    rows = [change(10, 92, 1), change(10, 90, 3), change(10, 91, 2), end(10, 100, 3)]
    [transaction] = assemble(rows, cursor=0)
    assert [event.lsn for event in transaction.events] == [90, 91, 92]


def test_rows_that_share_an_lsn_are_different_events_in_a_fixed_order() -> None:
    rows = [change(10, 90, 2), change(10, 90, 1), change(10, 90, 1, table="accounts")]
    marker_row = end(10, 100, 3)
    [transaction] = assemble([*rows, marker_row], cursor=0)
    assert [(event.source_table, event.key) for event in transaction.events] == [
        ("accounts", '{"id": 1}'),
        ("journal_lines", '{"id": 1}'),
        ("journal_lines", '{"id": 2}'),
    ]
    assert assemble([marker_row, *reversed(rows)], cursor=0) == [transaction]


def test_a_repeated_event_does_not_stand_in_for_a_missing_one() -> None:
    rows = [change(10, 90, 1, offset=0), change(10, 90, 1, offset=1), end(10, 100, 2)]
    assert assemble(rows, cursor=0) == []


def test_a_repeated_event_appears_once() -> None:
    rows = [change(10, 90, 1, offset=0), change(10, 91, 2, offset=1), change(10, 90, 1, offset=2)]
    [transaction] = assemble([*rows, end(10, 100, 2)], cursor=0)
    assert [event.lsn for event in transaction.events] == [90, 91]


def test_two_changes_of_one_row_are_two_events() -> None:
    rows = [change(10, 90, 1, table="accounts"), change(10, 91, 1, table="accounts", op="u")]
    [transaction] = assemble([*rows, end(10, 100, 2)], cursor=0)
    assert [event.op for event in transaction.events] == ["c", "u"]


def test_a_repeated_end_marker_counts_once() -> None:
    rows = [change(10, 90), end(10, 100, 1, offset=0), end(10, 100, 1, offset=1)]
    assert ids(assemble(rows, cursor=0)) == [10]


def test_a_marker_at_or_below_the_cursor_is_already_applied() -> None:
    rows = [change(10, 90), end(10, 100, 1), change(11, 110), end(11, 120, 1)]
    assert ids(assemble(rows, cursor=99)) == [10, 11]
    assert ids(assemble(rows, cursor=100)) == [11]
    assert ids(assemble(rows, cursor=120)) == []


def test_an_event_below_the_cursor_belongs_to_a_transaction_that_commits_after_it() -> None:
    # Transaction 10 writes at 80 and commits at 120. Transaction 11 starts and ends in between.
    rows = [change(10, 80, 1), change(11, 90, 2), end(11, 100, 1), change(10, 110, 3), end(10, 120, 2)]
    assert ids(assemble(rows, cursor=0)) == [11, 10]

    [transaction] = assemble(rows, cursor=100)
    assert [event.lsn for event in transaction.events] == [80, 110]


def test_commit_order_is_not_transaction_id_order() -> None:
    rows = [change(10, 90, 1), change(11, 91, 2), end(11, 100, 1), end(10, 110, 1)]
    transactions = assemble(rows, cursor=0)
    assert [(t.source_tx_id, t.end_lsn) for t in transactions] == [(11, 100), (10, 110)]


def test_a_second_begin_marker_changes_nothing() -> None:
    rows = [begin(10, 90), begin(10, 91), change(10, 90, 1), end(10, 100, 2)]
    assert assemble(rows, cursor=0) == []
    assert ids(assemble([*rows, change(10, 91, 2)], cursor=0)) == [10]


def test_a_truncate_has_no_key_and_still_counts() -> None:
    rows = [change(10, 90, None, table=table, op="t") for table in ("accounts", "journal_lines")]
    [transaction] = assemble([*rows, end(10, 100, 2)], cursor=0)
    assert [(e.source_table, e.op, e.key, e.after) for e in transaction.events] == [
        ("accounts", "t", None, None),
        ("journal_lines", "t", None, None),
    ]


def test_more_events_than_the_marker_counts_is_an_error() -> None:
    rows = [change(10, 90, 1), change(10, 91, 2), end(10, 100, 1)]
    with pytest.raises(ValueError, match=r"source transaction 10 has 2 distinct events .* counts 1"):
        assemble(rows, cursor=0)


# Postgres uses its transaction ids again after 2^32 transactions. Below, 10 is used twice: the older
# transaction writes at 90 and 91 and ends at 100, the newer one writes at 210 and ends at 220.
OLDER = [change(10, 90, 1), change(10, 91, 2), end(10, 100, 2)]
NEWER = [change(10, 210, 3), end(10, 220, 1)]


def test_an_older_transaction_with_the_same_id_lends_it_no_event() -> None:
    sent_again = change(10, 90, 1, offset=7)
    [transaction] = assemble([sent_again, *NEWER, *OLDER], cursor=100)
    assert (transaction.source_tx_id, transaction.end_lsn) == (10, 220)
    assert [event.lsn for event in transaction.events] == [210]


def test_an_event_of_an_older_transaction_does_not_stand_in_for_a_missing_one() -> None:
    # By the id alone, two events would be found for a marker that counts two.
    older = [change(10, 90, 1), end(10, 100, 1)]
    newer = [change(10, 210, 3), end(10, 220, 2)]
    assert assemble([*older, *newer], cursor=100) == []
    [transaction] = assemble([*older, *newer, change(10, 211, 4)], cursor=100)
    assert [event.lsn for event in transaction.events] == [210, 211]


def test_a_later_transaction_with_the_same_id_lends_it_no_event_either() -> None:
    """A run reads the markers up to its checkpoint, and the events of a later transaction as well."""
    newer_without_its_marker = NEWER[:1]
    [transaction] = assemble([*OLDER, *newer_without_its_marker], cursor=0)
    assert [event.lsn for event in transaction.events] == [90, 91]


def test_an_event_below_the_cursor_is_kept_when_the_id_was_used_before() -> None:
    # It lies below the cursor and past the older transaction's end: the newer one wrote it early.
    rows = [*OLDER, change(10, 130, 3), change(11, 140, 4), end(11, 150, 1), change(10, 210, 5)]
    [transaction] = assemble([*rows, end(10, 220, 2)], cursor=150)
    assert [event.lsn for event in transaction.events] == [130, 210]


@pytest.mark.parametrize("rows", [[*OLDER, *NEWER], [*NEWER, *OLDER], [OLDER[-1], NEWER[-1]]])
def test_two_transactions_with_one_id_above_the_cursor_are_an_error(rows: list[Row]) -> None:
    with pytest.raises(ReusedTransactionId, match=r"have the id 10; they end at LSN 100 and 220"):
        assemble(rows, cursor=99)


def test_a_marker_sent_twice_is_not_a_reused_id() -> None:
    assert ids(assemble([*NEWER, end(10, 220, 1, offset=9)], cursor=100)) == [10]
