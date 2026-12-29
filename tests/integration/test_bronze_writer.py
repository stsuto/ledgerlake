"""The bronze writer against the real Kafka, catalog and object store.

Every test has topics and lake tables of its own, filled with the recorded events. "Exactly once"
always means the same check: the positions in the table are the positions in Kafka, each one time.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pytest
from confluent_kafka import Producer, TopicPartition
from confluent_kafka.admin import AdminClient
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import CommitFailedException, CommitStateUnknownException
from pyiceberg.io import load_file_io
from pyiceberg.table import Table

from lake import crashpoints, stack
from lake.bronze.writer import CREDENTIALS_EXPIRY, OFFSETS_PROPERTY, BronzeWriter
from lake.catalog import connect_catalog
from lake.settings import REPO_ROOT, LakeSettings, StackSettings
from lake.setup import create_tables
from lake.tables import BRONZE_EVENTS, LakeNames, arrow_table
from lake.topics import PREFIX, TOPICS, TRANSACTION_TOPIC, create_topics
from source.seeder.redelivery import read_all, redeliver
from tests.fixtures.recording import bronze_rows, messages

TIMEOUT_SECONDS = 60
ACCOUNTS = "public.accounts"

# The writer as a process of its own, on the topics and the table of one test.
WRITER_PROCESS = """
import sys
from lake.bronze.writer import BronzeWriter, run
from lake.catalog import connect_catalog
from lake.settings import load_lake_settings

table_name, transaction_topic, *topics = sys.argv[1:]
settings = load_lake_settings()
run(BronzeWriter(settings.kafka_bootstrap, connect_catalog(settings), table_name=table_name,
                 topics=tuple(topics), transaction_topic=transaction_topic,
                 batch_messages=100, batch_milliseconds=500))
"""


@dataclass(frozen=True)
class Bronze:
    """Five topics and a lake that belong to one test."""

    settings: LakeSettings
    prefix: str
    names: LakeNames

    def topic(self, recorded: str) -> str:
        return self.prefix + recorded.removeprefix(PREFIX)

    @property
    def topics(self) -> tuple[str, ...]:
        return tuple(self.topic(topic) for topic in TOPICS)

    def writer(self, catalog: Catalog | None = None, batch_messages: int = 1000) -> BronzeWriter:
        return BronzeWriter(
            self.settings.kafka_bootstrap,
            catalog or connect_catalog(self.settings),
            table_name=self.names.bronze_events,
            topics=self.topics,
            transaction_topic=self.topic(TRANSACTION_TOPIC),
            batch_messages=batch_messages,
            batch_milliseconds=500,
        )

    def writer_process(self, crash_point: str = "") -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                *(sys.executable, "-c", WRITER_PROCESS, self.names.bronze_events),
                *(self.topic(TRANSACTION_TOPIC), *self.topics),
            ],
            cwd=REPO_ROOT,
            env={
                **os.environ,
                "KAFKA_BOOTSTRAP": self.settings.kafka_bootstrap,
                "LAKEKEEPER_URL": self.settings.lakekeeper_url,
                crashpoints.VARIABLE: crash_point,
            },
            capture_output=True,
            text=True,
            timeout=TIMEOUT_SECONDS,
            check=False,
        )

    def produce(self, wanted: Callable[[dict[str, Any]], bool] = lambda _: True) -> None:
        """Send recorded messages, by default all 280. `wanted` must leave no gap in a topic."""
        producer = Producer({"bootstrap.servers": self.settings.kafka_bootstrap})
        for message in filter(wanted, messages()):
            producer.produce(self.topic(message["topic"]), key=message["key"], value=message["value"])
        assert producer.flush(TIMEOUT_SECONDS) == 0

    def table(self) -> Table:
        return connect_catalog(self.settings).load_table(self.names.bronze_events)

    def delete_records_before(self, topic: str, offset: int) -> None:
        position = TopicPartition(topic, 0, offset)
        admin = AdminClient({"bootstrap.servers": self.settings.kafka_bootstrap})
        admin.delete_records([position])[position].result(TIMEOUT_SECONDS)

    def recreate_topic(self, topic: str) -> None:
        admin = AdminClient({"bootstrap.servers": self.settings.kafka_bootstrap})
        admin.delete_topics([topic])[topic].result(TIMEOUT_SECONDS)
        deadline = time.monotonic() + TIMEOUT_SECONDS
        while topic in admin.list_topics(timeout=TIMEOUT_SECONDS).topics:  # until Kafka reports it gone
            assert time.monotonic() < deadline, f"{topic} was not deleted"
        create_topics(self.settings.kafka_bootstrap, (topic,))


@pytest.fixture
def bronze(lake_stack: StackSettings) -> Bronze:
    unique = uuid.uuid4().hex[:8]
    lake = Bronze(lake_stack.lake, prefix=f"test-{unique}", names=LakeNames(suffix=f"_{unique}"))
    create_topics(lake.settings.kafka_bootstrap, lake.topics)
    create_tables(connect_catalog(lake.settings), lake.names)
    return lake


def write_up_to(writer: BronzeWriter, events: int) -> None:
    """Write batches until the offsets add up to `events`: every topic starts at 0."""
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while sum(writer.offsets.values()) < events:
        assert time.monotonic() < deadline, f"{writer.offsets} after {TIMEOUT_SECONDS} s"
        writer.write_batch()


def positions(table: Table, snapshot_id: int | None = None) -> list[tuple[str, int, int]]:
    rows = table.scan(selected_fields=("topic", "partition", "offset"), snapshot_id=snapshot_id)
    return sorted((row["topic"], row["partition"], row["offset"]) for row in rows.to_arrow().to_pylist())


def stored_offsets(table: Table, snapshot_id: int | None = None) -> dict[str, int]:
    snapshot = table.snapshot_by_id(snapshot_id) if snapshot_id else table.current_snapshot()
    assert snapshot is not None
    assert snapshot.summary is not None
    offsets: dict[str, int] = json.loads(snapshot.summary.additional_properties[OFFSETS_PROPERTY])
    return offsets


def positions_before(offsets: dict[str, int]) -> list[tuple[str, int, int]]:
    """Every position below the given next offsets, one time each."""
    return sorted(
        (key.rpartition("/")[0], int(key.rpartition("/")[2]), offset)
        for key, end in offsets.items()
        for offset in range(end)
    )


def assert_exactly_once(bronze: Bronze) -> None:
    """All recorded messages are in the table once, and the offsets say so."""
    table = bronze.table()
    recorded = sorted((bronze.topic(m["topic"]), 0, m["offset"]) for m in messages())
    assert positions(table) == recorded
    assert positions_before(stored_offsets(table)) == recorded


def test_every_message_lands_once_and_unchanged(bronze: Bronze) -> None:
    bronze.produce()
    write_up_to(bronze.writer(), len(messages()))

    assert_exactly_once(bronze)
    written = bronze.table().scan().to_arrow().to_pylist()
    of_this_run = ("batch_id", "ingested_at")
    expected = [{**row, "topic": bronze.topic(row["topic"])} for row in bronze_rows()]
    for row in written + expected:
        for column in of_this_run:
            del row[column]
    assert sorted(written, key=str) == sorted(expected, key=str)


def test_each_snapshot_stores_the_offsets_of_exactly_its_rows(bronze: Bronze) -> None:
    """Checked for every commit, and with partitions that are idle in some of them: the topic of
    the checkpoints has no message at all."""
    writer = bronze.writer(batch_messages=20)
    bronze.produce(lambda m: m["topic"].endswith(ACCOUNTS))
    accounts = sum(m["topic"].endswith(ACCOUNTS) for m in messages())
    write_up_to(writer, accounts)
    bronze.produce(lambda m: not m["topic"].endswith(ACCOUNTS))
    write_up_to(writer, len(messages()))

    table = bronze.table()
    # Sorted, because the catalog does not return them in the order of the commits.
    snapshots = sorted(table.snapshots(), key=lambda snapshot: snapshot.sequence_number or 0)
    assert len(snapshots) >= len(messages()) / 20
    before = 0
    for snapshot in snapshots:
        offsets = stored_offsets(table, snapshot.snapshot_id)
        assert offsets.keys() == {f"{topic}/0" for topic in bronze.topics}
        assert positions(table, snapshot.snapshot_id) == positions_before(offsets)
        assert 0 < sum(offsets.values()) - before <= 20
        before = sum(offsets.values())


def test_a_restart_continues_after_the_last_commit(bronze: Bronze) -> None:
    bronze.produce(lambda m: m["offset"] < 10)
    write_up_to(bronze.writer(), 40)
    bronze.produce(lambda m: m["offset"] >= 10)
    restarted = bronze.writer()
    assert sum(restarted.offsets.values()) == 40
    write_up_to(restarted, len(messages()))
    assert_exactly_once(bronze)


def test_nothing_new_makes_no_commit(bronze: Bronze) -> None:
    bronze.produce()
    writer = bronze.writer()
    write_up_to(writer, len(messages()))
    before = bronze.table().current_snapshot()
    assert writer.write_batch() == 0
    assert bronze.table().current_snapshot() == before


def test_kafka_stores_no_offset_and_knows_no_group(bronze: Bronze) -> None:
    bronze.produce()
    writer = bronze.writer()
    write_up_to(writer, len(messages()))
    writer.close()  # a client with automatic commits would send its last one here
    admin = AdminClient({"bootstrap.servers": bronze.settings.kafka_bootstrap})
    groups = admin.list_consumer_groups().result(TIMEOUT_SECONDS)
    assert groups.errors == []
    assert "bronze-writer" not in [group.group_id for group in groups.valid]


def test_a_writer_killed_right_after_its_commit_leaves_no_duplicate_and_no_gap(bronze: Bronze) -> None:
    bronze.produce()
    landed = 0
    for _ in range(2):  # the second process starts from what the first one left
        killed = bronze.writer_process(crash_point="bronze.after_commit")
        assert killed.returncode == crashpoints.EXIT_CODE, killed.stderr
        table = bronze.table()
        assert len(positions(table)) > landed, "the crash point must come after the commit"
        landed = len(positions(table))
        assert positions(table) == positions_before(stored_offsets(table))
    assert landed < len(messages())

    write_up_to(bronze.writer(), len(messages()))
    assert_exactly_once(bronze)


def test_a_lost_commit_response_ends_the_writer_and_the_restart_does_not_repeat_it(
    bronze: Bronze, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog = connect_catalog(bronze.settings)
    commit_table = catalog.commit_table

    def commit_and_lose_the_response(*args: Any) -> None:
        commit_table(*args)
        raise CommitStateUnknownException("no response")

    monkeypatch.setattr(catalog, "commit_table", commit_and_lose_the_response)
    bronze.produce()
    with pytest.raises(CommitStateUnknownException):
        write_up_to(bronze.writer(catalog, batch_messages=100), len(messages()))

    restarted = bronze.writer()
    assert sum(restarted.offsets.values()) > 0, "the commit itself had succeeded"
    write_up_to(restarted, len(messages()))
    assert_exactly_once(bronze)


@pytest.mark.parametrize("already_written", [0, 40], ids=["empty table", "table with rows"])
def test_of_two_writers_on_the_same_offsets_the_late_one_fails(bronze: Bronze, already_written: int) -> None:
    if already_written:
        bronze.produce(lambda m: m["offset"] < 10)
        write_up_to(bronze.writer(), already_written)
    # Both have read their offsets before either commits.
    early, late = bronze.writer(), bronze.writer()
    assert early.offsets == late.offsets
    bronze.produce(lambda m: not already_written or m["offset"] >= 10)

    write_up_to(early, len(messages()))
    with pytest.raises(CommitFailedException):
        write_up_to(late, len(messages()))
    assert_exactly_once(bronze)


def expire_credentials(writer: BronzeWriter) -> None:
    """What an hour does to them: the token is refused, and its expiry time has passed."""
    expired = {"s3.session-token": "expired", CREDENTIALS_EXPIRY: "0"}
    writer._table.io = load_file_io({**writer._table.io.properties, **expired})


def test_expired_storage_credentials_are_renewed(bronze: Bronze) -> None:
    writer = bronze.writer()
    expire_credentials(writer)
    bronze.produce()
    write_up_to(writer, len(messages()))
    assert_exactly_once(bronze)


def test_renewing_credentials_does_not_let_a_late_writer_in(bronze: Bronze) -> None:
    early, late = bronze.writer(), bronze.writer()
    bronze.produce()
    write_up_to(early, len(messages()))
    expire_credentials(late)
    with pytest.raises(CommitFailedException):
        write_up_to(late, len(messages()))
    assert_exactly_once(bronze)


@pytest.mark.parametrize("cause", ["records deleted", "topic recreated"])
def test_a_stored_offset_that_no_longer_exists_ends_the_writer(bronze: Bronze, cause: str) -> None:
    accounts = bronze.topic(f"{PREFIX}.{ACCOUNTS}")
    bronze.produce(lambda m: m["offset"] < 10)
    write_up_to(bronze.writer(), 40)
    if cause == "records deleted":  # the stored offset, 10, is below the first one that is left
        bronze.produce(lambda m: m["offset"] >= 10 and m["topic"].endswith(ACCOUNTS))
        bronze.delete_records_before(accounts, 20)
    else:  # the stored offset is past the end of the new, empty topic
        bronze.recreate_topic(accounts)
    before = bronze.table().current_snapshot()

    ended = bronze.writer_process()

    assert ended.returncode == 1, ended.stderr
    assert f"cannot read {accounts}/0 at offset 10" in ended.stderr
    assert "Offset out of range" in ended.stderr
    assert bronze.table().current_snapshot() == before


def test_an_empty_table_does_not_hide_that_the_first_messages_are_gone(bronze: Bronze) -> None:
    accounts = bronze.topic(f"{PREFIX}.{ACCOUNTS}")
    bronze.produce(lambda m: m["topic"].endswith(ACCOUNTS))
    bronze.delete_records_before(accounts, 5)
    with pytest.raises(SystemExit, match="at offset 0"):
        write_up_to(bronze.writer(), len(messages()))
    assert bronze.table().current_snapshot() is None


def test_a_table_with_rows_but_no_offsets_ends_the_writer(bronze: Bronze) -> None:
    bronze.produce()
    bronze.table().append(arrow_table(BRONZE_EVENTS, bronze_rows()[:3]))
    ended = bronze.writer_process()
    assert ended.returncode == 1, ended.stderr
    assert "stores no offset" in ended.stderr
    assert len(positions(bronze.table())) == 3


def test_a_missing_topic_ends_the_writer(bronze: Bronze) -> None:
    with pytest.raises(SystemExit, match="no such topic: test-none"):
        BronzeWriter(
            bronze.settings.kafka_bootstrap,
            connect_catalog(bronze.settings),
            table_name=bronze.names.bronze_events,
            topics=(*bronze.topics, "test-none"),
        )


@pytest.fixture
def container(lake_stack: StackSettings) -> Iterator[StackSettings]:
    """The stack's own bronze writer, started again after the test for the tests that follow."""
    yield lake_stack
    stack.compose(lake_stack, "start", "bronze-writer")


def test_docker_stop_ends_the_container_cleanly(container: StackSettings) -> None:
    """Exit code 0 means that the writer ended its loop itself. Without its handler the signal would
    end the process in the middle of whatever it does, with exit code 143."""
    # Restart it, and look only at the log since then: the log also holds the lines of earlier
    # processes, and a wait for one of those would be over before this one has started.
    stack.compose(container, "stop", "bronze-writer")
    since = datetime.now(UTC).isoformat()
    stack.compose(container, "start", "bronze-writer")
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while "starting at" not in stack.compose(container, "logs", "--since", since, "bronze-writer"):
        assert time.monotonic() < deadline, stack.compose(container, "logs", "bronze-writer")
    stack.compose(container, "stop", "bronze-writer")
    state = json.loads(stack.compose(container, "ps", "--all", "--format", "json", "bronze-writer"))
    assert state["ExitCode"] == 0
    assert "bronze writer: stopped" in stack.compose(container, "logs", "--since", since, "bronze-writer")


def test_a_long_topic_can_be_sent_again(bronze: Bronze) -> None:
    """The fault `redelivery` on more messages than the client's queue takes, which are 100,000. The
    verifier got there by playing the demo four times on one stack."""
    topic, count = bronze.topics[0], 100_001
    producer = Producer({"bootstrap.servers": bronze.settings.kafka_bootstrap})
    for number in range(count):
        producer.produce(topic, value=str(number))
        if number % 10_000 == 0:
            assert producer.flush(TIMEOUT_SECONDS) == 0
    assert producer.flush(TIMEOUT_SECONDS) == 0

    assert redeliver(bronze.settings.kafka_bootstrap, (topic,)) == {topic: count}

    values = [value for _, value in read_all(bronze.settings.kafka_bootstrap, topic)]
    assert len(values) == 2 * count
    assert values[:count] == values[count:]
