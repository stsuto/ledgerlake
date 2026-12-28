"""One Kafka message as one row of `bronze.cdc_events`.

The envelope is the same for every source table. Row images stay JSON text, so nothing here
knows a column of the source. A message that does not have Debezium's shape raises: the writer
then stops with the event still in Kafka, instead of storing something it did not understand.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

from lake.topics import TRANSACTION_TOPIC

# `source_table` of a transaction marker. No Postgres table of the source has this name.
MARKER_TABLE = "_transaction"

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def to_row(
    *,
    topic: str,
    partition: int,
    offset: int,
    key: bytes | None,
    value: bytes,
    batch_id: str,
    ingested_at: datetime,
    transaction_topic: str = TRANSACTION_TOPIC,
) -> dict[str, Any]:
    message = json.loads(value)
    columns = _marker(message) if topic == transaction_topic else _change(message)
    return {
        **columns,
        "topic": topic,
        "partition": partition,
        "offset": offset,
        # As received: Debezium sends the same bytes when it sends an event a second time, and
        # the applier recognises a repeated event by table, key and LSN.
        "key": key.decode() if key is not None else None,
        "batch_id": batch_id,
        "ingested_at": ingested_at,
    }


def _marker(message: dict[str, Any]) -> dict[str, Any]:
    # A marker's id is "<transaction id>:<LSN>". The LSN part differs between the events of one
    # transaction, so only the first part can group them. On an END marker the LSN is the
    # position just past the commit record, so it rises in commit order.
    tx_id, lsn = message["id"].split(":")
    return {
        "source_table": MARKER_TABLE,
        "op": message["status"],  # BEGIN or END
        "lsn": int(lsn),
        "source_tx_id": int(tx_id),
        "source_ts": _timestamp(message["ts_ms"]),
        "before": None,
        "after": _json(message),
    }


def _change(message: dict[str, Any]) -> dict[str, Any]:
    source = message["source"]
    return {
        "source_table": source["table"],
        "op": message["op"],  # c, u, d, t (truncate) or r (snapshot read)
        "lsn": source["lsn"],
        "source_tx_id": source["txId"],
        "source_ts": _timestamp(source["ts_ms"]),
        "before": _json(message.get("before")),
        "after": _json(message.get("after")),
    }


def _timestamp(milliseconds: int) -> datetime:
    return EPOCH + timedelta(milliseconds=milliseconds)


def _json(value: dict[str, Any] | None) -> str | None:
    return None if value is None else json.dumps(value, ensure_ascii=False, separators=(",", ":"))
