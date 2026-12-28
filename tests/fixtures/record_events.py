"""Record what is in the five Kafka topics, as the input of the applier's tests.

    uv run ledgerlake dev up
    uv run ledgerlake dev seed --seed 7 --operations 8 --merchants 2
    uv run python -m tests.fixtures.record_events

Each line of recorded_events.jsonl is one message with its position. Key and value are the text
Debezium sent, unchanged. The data is the seeder's: no real person or card is in it.
"""

from __future__ import annotations

import json

from confluent_kafka import Consumer, TopicPartition

from lake.settings import load_stack_settings
from lake.topics import TOPICS
from tests.fixtures.recording import RECORDING


def main() -> None:
    consumer = Consumer(
        {
            "bootstrap.servers": load_stack_settings().lake.kafka_bootstrap,
            "group.id": "recording",  # required by the client; no offset is ever committed
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
        }
    )
    lines: list[str] = []
    for topic in TOPICS:
        _, end = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=30)
        consumer.assign([TopicPartition(topic, 0, 0)])
        for _ in range(end):
            message = consumer.poll(30)
            if message is None or message.error():
                raise SystemExit(f"{topic}: {message.error() if message else 'no message within 30 s'}")
            key, value = message.key(), message.value()
            assert value is not None
            lines.append(
                json.dumps(
                    {
                        "topic": topic,
                        "offset": message.offset(),
                        "key": key.decode() if key is not None else None,
                        "value": value.decode(),
                    }
                )
            )
    consumer.close()
    RECORDING.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print(f"{len(lines)} messages written to {RECORDING}")


if __name__ == "__main__":
    main()
