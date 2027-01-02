"""How far bronze has got. For the demo and the tests: a run does not need it, because its own
checkpoint tells it when everything has arrived."""

from __future__ import annotations

import json
import time

from confluent_kafka import Consumer, TopicPartition
from pyiceberg.catalog import Catalog

from lake.bronze.writer import OFFSETS_PROPERTY, partition_key
from lake.tables import LakeNames
from lake.topics import TOPICS

TIMEOUT_SECONDS = 120.0


def wait_until_bronze_has_every_message(
    bootstrap: str, catalog: Catalog, topics: tuple[str, ...] = TOPICS
) -> None:
    """Wait for every message that is in Kafka now. Also for those that Debezium did not send, such
    as the copies of `redeliver`: no source transaction stands behind them."""
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "progress"})
    ends = {
        partition_key(topic, 0): consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=30)[1]
        for topic in topics
    }
    consumer.close()
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        snapshot = catalog.load_table(LakeNames().bronze_events).current_snapshot()
        if snapshot is not None and snapshot.summary is not None:
            offsets = json.loads(snapshot.summary.additional_properties[OFFSETS_PROPERTY])
            if all(offsets[partition] >= end for partition, end in ends.items()):
                return
        time.sleep(0.5)
    raise TimeoutError(f"bronze did not get to {ends} in {TIMEOUT_SECONDS} s")
