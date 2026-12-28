"""The recorded events as Kafka messages and as bronze rows."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from functools import cache
from pathlib import Path
from typing import Any

from lake.bronze.envelope import to_row

RECORDING = Path(__file__).resolve().parent / "recorded_events.jsonl"
NOW = datetime(2026, 12, 28, tzinfo=UTC)


@cache
def messages() -> tuple[dict[str, Any], ...]:
    """topic, offset, key and value of each message, in topic order and then offset order."""
    return tuple(json.loads(line) for line in RECORDING.read_text(encoding="utf-8").splitlines())


def bronze_rows() -> list[dict[str, Any]]:
    """The rows the bronze writer makes of the recording."""
    return [
        to_row(
            topic=message["topic"],
            partition=0,
            offset=message["offset"],
            key=message["key"].encode() if message["key"] is not None else None,
            value=message["value"].encode(),
            batch_id="recording",
            ingested_at=NOW,
        )
        for message in messages()
    ]
