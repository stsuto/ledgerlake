"""Milestone 2: what `dev up` must leave behind, looked at from outside.

The builder's tests show that data flows. These look at the parts of the setup sequence in
SPEC.md, "Architecture", that data can flow without: one partition per topic, events kept for ever,
no topic created behind the stack's back, Debezium's heap limit, pinned images, and a second
`dev up` that leaves a healthy stack alone.
"""

from __future__ import annotations

import re
import uuid
from typing import Any

from confluent_kafka import KafkaError, Message, Producer
from confluent_kafka.admin import AdminClient

# The package re-exports the class without declaring it, which mypy's strict mode refuses.
from confluent_kafka.admin._config import ConfigResource

from lake import stack
from lake.settings import REPO_ROOT, StackSettings
from lake.topics import TOPICS, TRANSACTION_TOPIC
from source.connection import connect
from tests.support import SUPERUSER

TIMEOUT_SECONDS = 30
CAPTURE_SERVICES = ("debezium", "bronze-writer")


def admin(settings: StackSettings) -> AdminClient:
    return AdminClient({"bootstrap.servers": settings.lake.kafka_bootstrap})


def container_ids(settings: StackSettings) -> dict[str, str]:
    return {
        service: stack.compose(settings, "--profile", "capture", "ps", "--quiet", service).strip()
        for service in ("source-db", "kafka", "silo", "lakekeeper", *CAPTURE_SERVICES)
    }


def test_the_five_topics_have_one_partition_each(lake_stack: StackSettings) -> None:
    """One partition keeps the markers in commit order, which is the one thing that assembly
    relies on and could not notice the lack of (ADR-0007)."""
    assert len(TOPICS) == 5
    assert TRANSACTION_TOPIC in TOPICS
    existing = admin(lake_stack).list_topics(timeout=TIMEOUT_SECONDS).topics
    for topic in TOPICS:
        assert topic in existing
        assert len(existing[topic].partitions) == 1, topic


def test_the_five_topics_keep_their_events_for_ever(lake_stack: StackSettings) -> None:
    """With Kafka's default of seven days, a writer that was stopped for longer would find its
    stored offsets gone."""
    resources = [ConfigResource(ConfigResource.Type.TOPIC, topic) for topic in TOPICS]
    client = admin(lake_stack)  # kept in a name: the answers arrive only while the client lives
    for resource, future in client.describe_configs(resources).items():
        assert future.result(TIMEOUT_SECONDS)["retention.ms"].value == "-1", resource


def test_kafka_does_not_create_a_topic_that_dev_up_did_not_create(lake_stack: StackSettings) -> None:
    """With automatic creation on, a wrong topic name in Debezium's configuration would make a new
    topic that the bronze writer never reads, and the events would be lost without an error."""
    topic = f"verify-nobody-created-{uuid.uuid4().hex[:8]}"
    errors: list[KafkaError | None] = []

    def delivered(error: KafkaError | None, _: Message) -> None:
        errors.append(error)

    # A producer asks the broker to create a missing topic if the broker allows it.
    producer = Producer({"bootstrap.servers": lake_stack.lake.kafka_bootstrap, "message.timeout.ms": 5000})
    producer.produce(topic, value=b"{}", on_delivery=delivered)
    producer.flush(TIMEOUT_SECONDS)

    assert len(errors) == 1
    assert errors[0] is not None, "the message was accepted, so the topic was created"
    assert topic not in admin(lake_stack).list_topics(timeout=TIMEOUT_SECONDS).topics


def test_debeziums_jvm_runs_with_a_heap_limit(lake_stack: StackSettings) -> None:
    """Read from the running process, not from compose.yaml: the image's start script decides
    whether JAVA_OPTS reaches the JVM at all."""
    command_lines = stack.compose(
        lake_stack,
        *("--profile", "capture", "exec", "-T", "debezium"),
        *("sh", "-c", "cat /proc/[0-9]*/cmdline | tr '\\0' ' '"),
    )
    assert "io.debezium.server.Main" in command_lines
    assert re.search(r"-Xmx\d+[mMgG]\b", command_lines), command_lines


def test_debezium_reads_from_the_one_slot_that_setup_created(lake_stack: StackSettings) -> None:
    with connect(lake_stack.source, SUPERUSER) as conn:
        slots = conn.execute("SELECT slot_name, plugin, active FROM pg_replication_slots").fetchall()
        published = conn.execute(
            "SELECT tablename FROM pg_publication_tables WHERE pubname = 'ledgerlake' ORDER BY tablename"
        ).fetchall()
    assert slots == [("ledgerlake", "pgoutput", True)]
    assert [table for (table,) in published] == [
        "accounts",
        "journal_entries",
        "journal_lines",
        "source_checkpoints",
    ]


def test_every_image_is_pinned_to_a_version() -> None:
    """SPEC.md, "Repo layout and conventions": every image is pinned by version tag, never `latest`."""
    compose = REPO_ROOT.joinpath("compose.yaml").read_text(encoding="utf-8")
    dockerfile = REPO_ROOT.joinpath("infra", "bronze-writer", "Dockerfile").read_text(encoding="utf-8")
    images = re.findall(r"(?m)^\s+image:\s*(\S+)", compose) + re.findall(r"(?m)^FROM\s+(\S+)", dockerfile)
    assert len(images) >= 8
    for image in images:
        name, _, tag = image.partition("@")[0].rpartition(":")
        assert name, f"{image} has no tag"
        assert tag != "latest", image
        assert re.search(r"\d", tag), f"{image}: the tag names no version"


def test_a_second_dev_up_leaves_a_running_stack_alone(lake_stack: StackSettings) -> None:
    """SPEC.md, "Architecture": `dev up` "skips a step whose result already exists". On a stack
    where everything runs and nothing in the repository has changed, that includes step 7: the
    bronze writer and Debezium keep running, in the containers they have."""
    before: dict[str, Any] = container_ids(lake_stack)
    assert all(before.values()), before

    stack.up(lake_stack)

    assert container_ids(lake_stack) == before
