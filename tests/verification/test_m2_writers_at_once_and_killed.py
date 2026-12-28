"""Milestone 2, the verifier's evidence row: "the writer killed after its commit, and two writers
at once: both leave no duplicate (topic, partition, offset)".

The builder's tests run two writers in one process, one after the other, and stop a writer at one
named crash point. Here the writers are separate processes that really run at the same time, and a
writer is killed wherever it happens to be: while it polls, while it writes its data file, or in
the middle of the commit. What must hold is the same in every case: each position of Kafka is in
the table one time, and the offsets of the latest snapshot say exactly that.

Every wait below is for a state that a process or the catalog reports, and has a deadline.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path

import pytest
from confluent_kafka import Producer
from pyiceberg.catalog import Catalog
from pyiceberg.table import Table

from lake.bronze.writer import OFFSETS_PROPERTY
from lake.catalog import connect_catalog
from lake.settings import REPO_ROOT, LakeSettings, StackSettings
from lake.setup import create_tables
from lake.tables import LakeNames
from lake.topics import PREFIX, TOPICS, TRANSACTION_TOPIC, create_topics
from tests.fixtures.recording import messages

TIMEOUT_SECONDS = 90.0
POLL_SECONDS = 0.05
STARTING = "bronze writer: starting at "
KILLS = 8

# The writer of `lake.bronze.writer`, unchanged, on the topics and the table of one test.
WRITER_PROCESS = """
import sys
from lake.bronze.writer import BronzeWriter, run
from lake.catalog import connect_catalog
from lake.settings import load_lake_settings

table_name, transaction_topic, batch_messages, *topics = sys.argv[1:]
settings = load_lake_settings()
run(BronzeWriter(settings.kafka_bootstrap, connect_catalog(settings), table_name=table_name,
                 topics=tuple(topics), transaction_topic=transaction_topic,
                 batch_messages=int(batch_messages), batch_milliseconds=200))
"""

Position = tuple[str, int, int]


@dataclass
class WriterProcess:
    process: subprocess.Popen[bytes]
    log: Path

    def output(self) -> str:
        return self.log.read_text(encoding="utf-8", errors="replace")

    def is_running(self) -> bool:
        return self.process.poll() is None

    def starting_offsets(self) -> dict[str, int]:
        """What the writer prints once it has loaded the table, before its first poll."""
        deadline = time.monotonic() + TIMEOUT_SECONDS
        while True:
            lines = [line for line in self.output().splitlines() if line.startswith(STARTING)]
            if lines:
                offsets: dict[str, int] = json.loads(lines[0].removeprefix(STARTING))
                return offsets
            assert self.is_running(), f"the writer ended before it started:\n{self.output()}"
            assert time.monotonic() < deadline, f"the writer did not start:\n{self.output()}"
            time.sleep(POLL_SECONDS)


@dataclass
class Lake:
    """Five topics and a bronze table that belong to one test."""

    settings: LakeSettings
    catalog: Catalog
    prefix: str
    names: LakeNames
    folder: Path
    started: list[WriterProcess] = field(default_factory=list)
    produced: Counter[str] = field(default_factory=Counter)

    def topic(self, recorded: str) -> str:
        return self.prefix + recorded.removeprefix(PREFIX)

    @property
    def topics(self) -> tuple[str, ...]:
        return tuple(self.topic(topic) for topic in TOPICS)

    def start_writer(self, batch_messages: int) -> WriterProcess:
        log = self.folder / f"writer-{len(self.started)}.log"
        with log.open("wb") as output:
            process = subprocess.Popen(
                [
                    *(sys.executable, "-c", WRITER_PROCESS, self.names.bronze_events),
                    *(self.topic(TRANSACTION_TOPIC), str(batch_messages), *self.topics),
                ],
                cwd=REPO_ROOT,
                env={
                    **os.environ,
                    "KAFKA_BOOTSTRAP": self.settings.kafka_bootstrap,
                    "LAKEKEEPER_URL": self.settings.lakekeeper_url,
                    "PYTHONUNBUFFERED": "1",
                },
                stdout=output,
                stderr=subprocess.STDOUT,
            )
        writer = WriterProcess(process, log)
        self.started.append(writer)
        return writer

    def produce_the_recording(self) -> None:
        """All 280 recorded messages once more. Kafka gives them the next offsets of each topic."""
        producer = Producer({"bootstrap.servers": self.settings.kafka_bootstrap})
        for message in messages():
            topic = self.topic(message["topic"])
            producer.produce(topic, key=message["key"], value=message["value"])
            self.produced[topic] += 1
        assert producer.flush(TIMEOUT_SECONDS) == 0

    def next_offsets_in_kafka(self) -> dict[str, int]:
        return {f"{topic}/0": self.produced[topic] for topic in self.topics}

    def table(self) -> Table:
        return self.catalog.load_table(self.names.bronze_events)

    def rows_in_bronze(self) -> int:
        """From the latest snapshot's summary, so that a wait does not read every data file."""
        snapshot = self.table().current_snapshot()
        if snapshot is None or snapshot.summary is None:
            return 0
        return int(snapshot.summary.additional_properties["total-records"])

    def assert_exactly_once(self, *, complete: bool) -> None:
        table = self.table()
        snapshot = table.current_snapshot()
        if snapshot is None:
            assert not complete
            return  # nothing was committed, so nothing can be there twice
        rows = table.scan(selected_fields=("topic", "partition", "offset")).to_arrow().to_pylist()
        found: list[Position] = sorted((row["topic"], row["partition"], row["offset"]) for row in rows)
        assert len(found) == len(set(found)), "a position is in bronze twice"
        assert snapshot.summary is not None
        offsets: dict[str, int] = json.loads(snapshot.summary.additional_properties[OFFSETS_PROPERTY])
        # The stored offsets describe exactly the rows: no gap below them, nothing at or above them.
        assert found == sorted(
            (key.rpartition("/")[0], int(key.rpartition("/")[2]), offset)
            for key, end in offsets.items()
            for offset in range(end)
        )
        if complete:
            assert offsets == self.next_offsets_in_kafka()


@pytest.fixture
def lake(lake_stack: StackSettings, tmp_path: Path) -> Iterator[Lake]:
    unique = uuid.uuid4().hex[:8]
    catalog = connect_catalog(lake_stack.lake)
    own = Lake(lake_stack.lake, catalog, f"verify-{unique}", LakeNames(suffix=f"_verify_{unique}"), tmp_path)
    create_topics(own.settings.kafka_bootstrap, own.topics)
    create_tables(catalog, own.names)
    yield own
    for writer in own.started:  # whatever a test left running
        if writer.is_running():
            writer.process.kill()
        writer.process.wait(TIMEOUT_SECONDS)


def test_two_writer_processes_at_once_leave_no_duplicate(lake: Lake) -> None:
    """Three rounds. In each, two processes hold the same table state and read the same messages at
    the same time. One of them commits first; the other must fail on its first commit and end. It
    is then started again, as Docker would start it, and the next round begins.

    This does not replace the builder's test with two writers in one process: there the late
    writer commits long after the early one, here the two commit at nearly the same moment."""
    running = [lake.start_writer(batch_messages=100)]
    for _ in range(3):
        writers = [*running, lake.start_writer(batch_messages=100)]
        for writer in writers:
            # Both have loaded the table and neither has anything to commit: the same state.
            assert writer.starting_offsets().keys() == lake.next_offsets_in_kafka().keys()
            assert writer.is_running(), writer.output()
        lake.produce_the_recording()

        deadline = time.monotonic() + TIMEOUT_SECONDS
        while lake.rows_in_bronze() < sum(lake.produced.values()):
            assert any(writer.is_running() for writer in writers), [writer.output() for writer in writers]
            assert time.monotonic() < deadline, "bronze did not catch up"
            time.sleep(POLL_SECONDS)
        # The writer that lost has ended by now or ends now: its commit was refused, because it
        # was built on a snapshot that is no longer `main`.
        while all(writer.is_running() for writer in writers):
            assert time.monotonic() < deadline, "two writers on the same offsets both keep running"
            time.sleep(POLL_SECONDS)

        ended = [writer for writer in writers if not writer.is_running()]
        running = [writer for writer in writers if writer.is_running()]
        assert len(ended) == 1, [writer.output() for writer in ended]
        assert ended[0].process.returncode == 1, ended[0].output()
        assert "CommitFailedException" in ended[0].output()
        lake.assert_exactly_once(complete=True)

    assert lake.rows_in_bronze() == 3 * len(messages())


def test_a_writer_killed_at_any_moment_leaves_no_duplicate_and_no_gap(lake: Lake) -> None:
    """No crash point: the process is killed the moment the catalog shows one more commit, so the
    kill lands wherever the writer is in its next batch. Small batches give it many commits."""
    for kill in range(KILLS):
        if sum(lake.produced.values()) - lake.rows_in_bronze() < len(messages()) // 2:
            lake.produce_the_recording()  # so that every writer finds work, however late its kill
        # One, two or three commits further on, so that the kill does not always follow a start.
        wanted = len(lake.table().metadata.snapshots) + 1 + kill % 3
        writer = lake.start_writer(batch_messages=7)
        deadline = time.monotonic() + TIMEOUT_SECONDS
        # The second condition ends the wait if the writer got through everything first.
        while len(lake.table().metadata.snapshots) < wanted and lake.rows_in_bronze() < sum(
            lake.produced.values()
        ):
            assert writer.is_running(), writer.output()
            assert time.monotonic() < deadline, writer.output()
        writer.process.kill()
        writer.process.wait(TIMEOUT_SECONDS)
        lake.assert_exactly_once(complete=False)

    # The writer after the last kill is left alone until bronze has caught up.
    last = lake.start_writer(batch_messages=100)
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while lake.rows_in_bronze() < sum(lake.produced.values()):
        assert last.is_running(), last.output()
        assert time.monotonic() < deadline, last.output()
        time.sleep(POLL_SECONDS)
    lake.assert_exactly_once(complete=True)
    # And a writer that starts now continues exactly where Kafka ends.
    assert lake.start_writer(batch_messages=7).starting_offsets() == lake.next_offsets_in_kafka()
