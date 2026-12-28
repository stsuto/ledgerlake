"""The five Kafka topics: one per captured table, and one for the transaction markers."""

from __future__ import annotations

from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic

# `topic.prefix` in infra/debezium/application.properties. Debezium builds the names from it.
PREFIX = "ledger"
CAPTURED_TABLES = ("accounts", "journal_entries", "journal_lines", "source_checkpoints")
TRANSACTION_TOPIC = f"{PREFIX}.transaction"
TOPICS = (*(f"{PREFIX}.public.{table}" for table in CAPTURED_TABLES), TRANSACTION_TOPIC)

TIMEOUT_SECONDS = 30


def create_topics(bootstrap: str, topics: tuple[str, ...] = TOPICS) -> list[str]:
    """Create the topics that do not exist yet, and return their names."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = admin.list_topics(timeout=TIMEOUT_SECONDS).topics
    missing = [topic for topic in topics if topic not in existing]
    if not missing:
        return []  # the client rejects an empty list
    new_topics = [
        NewTopic(
            topic,
            # One partition, so that the events of one table, and the markers, stay in order.
            num_partitions=1,
            replication_factor=1,
            # For ever. With Kafka's default of seven days, a writer that was stopped for longer
            # would find its stored offsets gone.
            config={"retention.ms": "-1"},
        )
        for topic in missing
    ]
    for future in admin.create_topics(new_topics).values():
        future.result(timeout=TIMEOUT_SECONDS)
    return missing
