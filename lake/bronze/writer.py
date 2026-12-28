"""The bronze writer: a Kafka consumer that appends every message to `bronze.cdc_events`, once.

The next offset of every partition is stored in the snapshot that holds the messages before it.
Rows and offsets are therefore one Iceberg commit: after a crash at any step, the table says
exactly which messages it has. Kafka itself is never told how far the writer is.

Whenever something is not as expected, the process ends instead of trying to repair it. Docker
starts it again, and the restart believes only what the table says.
"""

from __future__ import annotations

import json
import signal
import threading
import time
import uuid
from datetime import UTC, datetime
from typing import Any

from confluent_kafka import Consumer, Message, TopicPartition
from pyiceberg.catalog import Catalog
from pyiceberg.table.snapshots import Snapshot

from lake.bronze.envelope import to_row
from lake.catalog import connect_catalog
from lake.crashpoints import crash_point
from lake.settings import load_lake_settings
from lake.tables import BRONZE_EVENTS, LakeNames, arrow_table
from lake.topics import TOPICS, TRANSACTION_TOPIC

OFFSETS_PROPERTY = "ledgerlake.offsets"

# A commit happens when either limit is reached.
BATCH_MESSAGES = 1000
BATCH_MILLISECONDS = 2000

KAFKA_TIMEOUT_SECONDS = 30

CREDENTIALS_EXPIRY = "s3.session-token-expires-at-ms"
RENEW_CREDENTIALS_SECONDS = 300


class BronzeWriter:
    def __init__(
        self,
        bootstrap: str,
        catalog: Catalog,
        *,
        table_name: str = LakeNames().bronze_events,
        topics: tuple[str, ...] = TOPICS,
        transaction_topic: str = TRANSACTION_TOPIC,
        batch_messages: int = BATCH_MESSAGES,
        batch_milliseconds: int = BATCH_MILLISECONDS,
    ) -> None:
        self._catalog = catalog
        self._table_name = table_name
        self._transaction_topic = transaction_topic
        self._batch_messages = batch_messages
        self._batch_milliseconds = batch_milliseconds
        self._consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                # The client refuses to start without a group id. The writer joins no group: it
                # assigns its partitions itself, and commits no offset.
                "group.id": "bronze-writer",
                "enable.auto.commit": False,
                # The default jumps to the end of the topic when an offset no longer exists, and
                # the messages in between would be missing without an error.
                "auto.offset.reset": "error",
            }
        )
        partitions = _partitions(self._consumer, topics)
        # Loaded once, together with the offsets, and never refreshed. A commit names the snapshot
        # it builds on, so if another writer has committed since, the catalog refuses ours. On
        # refreshed metadata it would accept it, and the same messages would be in bronze twice.
        self._table = catalog.load_table(table_name)
        self.offsets = starting_offsets(self._table.current_snapshot(), partitions)
        self._consumer.assign(
            [
                TopicPartition(topic, partition, self.offsets[partition_key(topic, partition)])
                for topic, partition in partitions
            ]
        )

    def write_batch(self) -> int:
        """Wait for messages, commit what arrived, and return how many that were."""
        messages = self._consumer.consume(self._batch_messages, timeout=self._batch_milliseconds / 1000)
        for message in messages:
            # The client reports an offset out of range once, as a message with an error, and then
            # stays silent about that partition. Ignoring it would lose the partition for good.
            if error := message.error():
                raise SystemExit(
                    f"bronze writer: cannot read {message.topic()}/{message.partition()} "
                    f"at offset {message.offset()}: {error.str()}"
                )
        if messages:
            self._commit(messages)
        return len(messages)

    def close(self) -> None:
        self._consumer.close()

    def _commit(self, messages: list[Message]) -> None:
        batch_id = uuid.uuid4().hex
        ingested_at = datetime.now(UTC)
        rows: list[dict[str, Any]] = []
        for message in messages:
            topic, partition, offset = message.topic(), message.partition(), message.offset()
            value = message.value()
            if topic is None or partition is None or offset is None or value is None:
                # A tombstone: Debezium is configured not to send any.
                raise SystemExit(f"bronze writer: {topic}/{partition} at offset {offset} has no value")
            rows.append(
                to_row(
                    topic=topic,
                    partition=partition,
                    offset=offset,
                    key=message.key(),
                    value=value,
                    batch_id=batch_id,
                    ingested_at=ingested_at,
                    transaction_topic=self._transaction_topic,
                )
            )
        offsets = next_offsets(self.offsets, rows)
        self._renew_credentials()
        # No error is caught here. After a lost response nobody knows whether the commit happened;
        # only a new start, which reads the offsets from the table, can tell.
        self._table.append(
            arrow_table(BRONZE_EVENTS, rows),
            snapshot_properties={OFFSETS_PROPERTY: json.dumps(offsets, sort_keys=True)},
        )
        crash_point("bronze.after_commit")
        self.offsets = offsets
        print(f"bronze writer: {len(rows)} events committed as batch {batch_id}", flush=True)

    def _renew_credentials(self) -> None:
        """The catalog's credentials for object storage end after an hour, and PyIceberg does not
        renew them: the writer would fail every hour. Only the credentials are taken from the newly
        loaded table. Taking its metadata too would be the refresh that lets a duplicate in."""
        expires_at = self._table.io.properties.get(CREDENTIALS_EXPIRY)
        if expires_at is not None and int(expires_at) / 1000 - time.time() < RENEW_CREDENTIALS_SECONDS:
            self._table.io = self._catalog.load_table(self._table_name).io


def partition_key(topic: str, partition: int) -> str:
    return f"{topic}/{partition}"


def starting_offsets(snapshot: Snapshot | None, partitions: list[tuple[str, int]]) -> dict[str, int]:
    """The offsets stored in the latest snapshot, or zero for every partition of an empty table."""
    properties = snapshot.summary.additional_properties if snapshot and snapshot.summary else {}
    stored: dict[str, int] = json.loads(properties.get(OFFSETS_PROPERTY, "{}"))
    keys = [partition_key(topic, partition) for topic, partition in partitions]
    missing = [key for key in keys if key not in stored]
    table_is_empty = snapshot is None or properties.get("total-records") == "0"
    if missing and not table_is_empty:
        # Starting at 0 could write messages a second time, starting at the end could skip some.
        raise SystemExit(
            f"bronze writer: the table has rows, but its latest snapshot stores no offset for "
            f"{', '.join(missing)}"
        )
    # 0 and not "the earliest": if the first messages are gone already, that is an error too.
    return dict.fromkeys(missing, 0) | stored


def next_offsets(current: dict[str, int], rows: list[dict[str, Any]]) -> dict[str, int]:
    """`current`, moved past every row. A partition without new messages keeps its offset: a start
    reads the latest snapshot only, so every snapshot must have them all."""
    return current | {partition_key(row["topic"], row["partition"]): row["offset"] + 1 for row in rows}


def _partitions(consumer: Consumer, topics: tuple[str, ...]) -> list[tuple[str, int]]:
    """Every partition of the topics. The client says nothing when it is assigned a topic that does
    not exist, so a missing one is looked for here."""
    existing = consumer.list_topics(timeout=KAFKA_TIMEOUT_SECONDS).topics
    if missing := [topic for topic in topics if topic not in existing]:
        raise SystemExit(f"bronze writer: no such topic: {', '.join(missing)}")
    return [(topic, partition) for topic in topics for partition in existing[topic].partitions]


def run(writer: BronzeWriter) -> None:
    """Write batches until SIGTERM (`docker stop`) or SIGINT (Ctrl+C)."""
    stopping = threading.Event()
    for number in (signal.SIGTERM, signal.SIGINT):
        # The handler only sets a flag, so a signal never interrupts a commit.
        signal.signal(number, lambda *_: stopping.set())
    print(f"bronze writer: starting at {json.dumps(writer.offsets, sort_keys=True)}", flush=True)
    try:
        while not stopping.is_set():
            writer.write_batch()
    finally:
        writer.close()
    print("bronze writer: stopped", flush=True)


def main() -> None:
    settings = load_lake_settings()
    run(BronzeWriter(settings.kafka_bootstrap, connect_catalog(settings)))


if __name__ == "__main__":
    main()
