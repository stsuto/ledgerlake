"""The bronze envelope, from messages that Debezium really sent (tests/fixtures)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from lake.bronze.envelope import to_row
from lake.tables import BRONZE_EVENTS, arrow_table
from tests.fixtures.recording import NOW, bronze_rows, messages


def convert(value: dict[str, Any], topic: str = "ledger.public.accounts") -> dict[str, Any]:
    return to_row(
        topic=topic,
        partition=0,
        offset=0,
        key=None,
        value=json.dumps(value).encode(),
        batch_id="b",
        ingested_at=NOW,
    )


def test_every_recorded_message_fits_the_bronze_schema() -> None:
    table = arrow_table(BRONZE_EVENTS, bronze_rows())
    assert table.num_rows == len(messages()) == 280


def test_an_account_update_keeps_both_images() -> None:
    row = next(r for r in bronze_rows() if r["source_table"] == "accounts" and r["op"] == "u")
    before, after = json.loads(row["before"]), json.loads(row["after"])
    assert before["id"] == after["id"] == json.loads(row["key"])["id"]
    assert after["version"] == before["version"] + 1


def test_a_marker_is_split_into_transaction_id_and_lsn() -> None:
    row = convert(
        {"status": "END", "id": "767:29762096", "event_count": 4, "ts_ms": 1798411198279},
        "ledger.transaction",
    )
    assert (row["source_table"], row["op"]) == ("_transaction", "END")
    assert (row["source_tx_id"], row["lsn"]) == (767, 29762096)
    assert json.loads(row["after"])["event_count"] == 4
    assert row["source_ts"] == datetime(2026, 12, 27, 22, 39, 58, 279000, tzinfo=UTC)


def test_a_truncate_has_no_key_and_no_images() -> None:
    row = convert({"op": "t", "source": {"table": "accounts", "lsn": 5, "txId": 7, "ts_ms": 0}})
    assert (row["op"], row["key"], row["before"], row["after"]) == ("t", None, None, None)


def test_a_message_without_debeziums_shape_is_refused() -> None:
    with pytest.raises(KeyError):
        convert({"id": 1})
