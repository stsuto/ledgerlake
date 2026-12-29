"""The fault in Kafka: messages that are already in a topic are produced again, byte for byte.

That is what Debezium does after a restart when its last position was not saved. Bronze keeps every
copy, because each has an offset of its own; the applier must take each change once.
"""

from __future__ import annotations

from collections.abc import Iterable

from confluent_kafka import Consumer, Producer, TopicPartition

TIMEOUT_SECONDS = 30
# The client keeps what it has not sent in a queue, which refuses the message after the 100,000th.
MAX_WAITING = 10_000


def redeliver(bootstrap: str, topics: Iterable[str]) -> dict[str, int]:
    """Produce every message of `topics` once more. Returns how many of each topic."""
    producer = Producer({"bootstrap.servers": bootstrap})
    sent = {}
    for topic in topics:
        messages = read_all(bootstrap, topic)
        for start in range(0, len(messages), MAX_WAITING):
            for key, value in messages[start : start + MAX_WAITING]:
                producer.produce(topic, value=value, key=key)
            if producer.flush(TIMEOUT_SECONDS):
                raise TimeoutError(f"Kafka did not take every message within {TIMEOUT_SECONDS} s")
        sent[topic] = len(messages)
    return sent


def read_all(bootstrap: str, topic: str) -> list[tuple[bytes | None, bytes | None]]:
    """Key and value of each message that is in the topic now. Every topic has one partition."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "redelivery",  # required by the client; no offset is ever committed
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
        }
    )
    try:
        # The end is read once, so the copies produced later are not read as well.
        _, end = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=TIMEOUT_SECONDS)
        consumer.assign([TopicPartition(topic, 0, 0)])
        messages: list[tuple[bytes | None, bytes | None]] = []
        while len(messages) < end:
            message = consumer.poll(TIMEOUT_SECONDS)
            if message is None or message.error():
                raise RuntimeError(f"{topic}: {message.error() if message else 'no message arrived'}")
            messages.append((message.key(), message.value()))
        return messages
    finally:
        consumer.close()
