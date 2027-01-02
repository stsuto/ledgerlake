"""Milestone 5a, the verifier's evidence row: "on the real pipeline, with Postgres, silver, the run
records and bronze before and after: a run while the lines topic is held back, and the run after it,
with no (topic, partition, offset) twice or missing".

The builder's scenario 6 runs the writer without the lines topic in a thread of the test, ends it
politely, and only then starts the usual writer. Two things are different here.

1. The writer without the lines topic is a process of its own, and it is killed, not asked to stop,
   while new traffic is arriving: wherever it is in its batch. The usual writer has to take over from
   what the table says.
2. The usual writer comes back while the other one is still running. Nobody waits for the first to
   end: a person starts the container again, or Docker does. From the first commit of the usual writer
   on, the other one holds an older state of the table, and its next commit would put the same
   messages into bronze a second time and store an older offset for the lines topic. It has to fail
   and end instead.

What "missing" is measured against is Kafka itself: the end of each topic, asked of the broker, once a
run has published and the source is quiet.

Every wait is for a state that the catalog, the broker or a process reports, and has a deadline.
"""

from __future__ import annotations

import os
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, TopicPartition
from pyiceberg.catalog import Catalog

from lake import stack
from lake.applier.run_records import latest_cursor, records
from lake.bronze import progress
from lake.catalog import connect_catalog
from lake.settings import REPO_ROOT, StackSettings
from lake.tables import LakeNames
from lake.topics import TOPICS, TRANSACTION_TOPIC
from source.connection import RUN, connect
from tests.integration.lakes import main_snapshots, published
from tests.integration.pipeline import (
    assert_silver_equals_source,
    ledgerlake,
    offsets_in_bronze,
    wait_until_bronze_has_every_message,
)
from tests.scenarios.faults import write_traffic
from tests.verification.test_m2_writers_at_once_and_killed import WRITER_PROCESS, WriterProcess

NAMES = LakeNames()
LINES_TOPIC = "ledger.public.journal_lines"
THE_OTHER_TOPICS = tuple(topic for topic in TOPICS if topic != LINES_TOPIC)
TIMEOUT_SECONDS = 120.0
POLL_SECONDS = 0.1


@dataclass(frozen=True)
class Seen:
    """What a reader of each part of the pipeline sees at one moment."""

    source: dict[str, int]  # rows in Postgres
    silver: dict[str, list[Any]]  # the ids on `main`
    snapshots: dict[str, int]
    records: list[dict[str, Any]]
    bronze: dict[tuple[str, int], list[int]]  # every offset, repeated ones included
    kafka: dict[tuple[str, int], int]  # the end of each topic


def look(settings: StackSettings, catalog: Catalog) -> Seen:
    with connect(settings.source, RUN) as conn:
        source = {}
        for table in ("accounts", "journal_entries", "journal_lines", "source_checkpoints"):
            row = conn.execute(f"SELECT count(*) FROM {table}".encode()).fetchone()
            assert row is not None
            source[table] = int(row[0])
    consumer = Consumer({"bootstrap.servers": settings.lake.kafka_bootstrap, "group.id": "verifier"})
    try:
        kafka = {
            (topic, 0): consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=30)[1]
            for topic in TOPICS
        }
    finally:
        consumer.close()
    return Seen(
        source=source,
        silver={table: [row["id"] for row in published(catalog, table)] for table in NAMES.silver},
        snapshots=main_snapshots(catalog, NAMES),
        records=records(catalog, NAMES),
        bronze=offsets_in_bronze(catalog),
        kafka=kafka,
    )


def show(title: str, seen: Seen) -> None:
    """For a person who runs this with `-s`: the numbers, place by place."""
    last = seen.records[-1]
    print(f"\n{title}")
    print(f"  Postgres    {seen.source}")
    print(f"  silver      { {table: len(ids) for table, ids in seen.silver.items()} }")
    print(f"  main        {seen.snapshots}")
    print(f"  run records {len(seen.records)}, the last one {last['state']} at cursor {last['cursor_lsn']}")
    print(f"  bronze      { {topic: len(offsets) for (topic, _), offsets in seen.bronze.items()} }")
    print(f"  Kafka       { {topic: end for (topic, _), end in seen.kafka.items()} }")


def container(settings: StackSettings, *command: str) -> None:
    stack.compose(settings, "--profile", "capture", *command, "bronze-writer")


@contextmanager
def writer_without_the_lines(settings: StackSettings, folder: Path) -> Iterator[WriterProcess]:
    """The writer of `lake.bronze.writer`, unchanged, as a process of its own on four of the five
    topics and on the real table. Whatever happens, it is gone afterwards and the container runs."""
    log = folder / f"writer-without-the-lines-{time.monotonic_ns()}.log"
    with log.open("wb") as output:
        process = subprocess.Popen(
            [
                *(sys.executable, "-c", WRITER_PROCESS, NAMES.bronze_events),
                *(TRANSACTION_TOPIC, "1000", *THE_OTHER_TOPICS),
            ],
            cwd=REPO_ROOT,
            env={
                **os.environ,
                "KAFKA_BOOTSTRAP": settings.lake.kafka_bootstrap,
                "LAKEKEEPER_URL": settings.lake.lakekeeper_url,
                "PYTHONUNBUFFERED": "1",
            },
            stdout=output,
            stderr=subprocess.STDOUT,
        )
    try:
        yield WriterProcess(process, log)
    finally:
        if process.poll() is None:
            process.kill()
        process.wait(TIMEOUT_SECONDS)
        # Also if something went wrong: the tests after this one need the writer.
        container(settings, "up", "-d")


def assert_bronze_is_kafka(settings: StackSettings, catalog: Catalog) -> Seen:
    """Every position of every topic is in bronze once. Asked when the source is quiet: a run has just
    published, so change capture has delivered everything up to its checkpoint, and nothing was written
    after that."""
    wait_until_bronze_has_every_message(settings, catalog)
    seen = look(settings, catalog)
    assert seen.bronze.keys() == seen.kafka.keys()
    for partition, end in seen.kafka.items():
        offsets = seen.bronze[partition]
        assert len(offsets) == len(set(offsets)), f"{partition}: a position is in bronze twice"
        assert offsets == list(range(end)), f"{partition}: bronze and Kafka differ"
    return seen


def test_lines_held_back_by_a_writer_that_is_then_killed(lake_stack: StackSettings, tmp_path: Path) -> None:
    catalog = connect_catalog(lake_stack.lake)
    write_traffic(lake_stack)
    assert "published" in ledgerlake(lake_stack, "run")
    before = assert_bronze_is_kafka(lake_stack, catalog)
    cursor = latest_cursor(catalog, NAMES)
    assert before.silver[NAMES.silver_lines]
    assert len(before.silver[NAMES.silver_lines]) == before.source["journal_lines"]

    container(lake_stack, "stop")
    with writer_without_the_lines(lake_stack, tmp_path) as writer:
        # It has read from the table how far the lines are, and will carry that on.
        assert writer.starting_offsets() == {f"{topic}/0": end for (topic, _), end in before.kafka.items()}
        write_traffic(lake_stack)
        progress.wait_until_bronze_has_every_message(
            lake_stack.lake.kafka_bootstrap, catalog, THE_OTHER_TOPICS
        )
        output = ledgerlake(lake_stack, "run", "--checkpoint-timeout", "15", exit_code=1)
        held = look(lake_stack, catalog)
        assert writer.is_running(), writer.output()
        show("before", before)
        show(f"while the lines are held back, after: {output.strip()}", held)

        # The run: a message, no record, and nothing in silver, not even a branch.
        assert output.startswith("run failed: checkpoint "), output
        assert "is not in bronze after 15 s" in output
        assert held.records == before.records
        assert held.snapshots == before.snapshots
        assert held.silver == before.silver
        for table in NAMES.silver:
            assert set(catalog.load_table(table).metadata.refs) == {"main"}
        # Its checkpoint is in the source, and it arrived: the other four topics flow.
        assert held.source["source_checkpoints"] == before.source["source_checkpoints"] + 1
        assert len(held.bronze["ledger.public.source_checkpoints", 0]) == (
            len(before.bronze["ledger.public.source_checkpoints", 0]) + 1
        )
        # The lines are in Postgres and in Kafka, and not one of them is in bronze.
        new_lines = held.source["journal_lines"] - before.source["journal_lines"]
        assert new_lines > 0
        assert held.kafka[LINES_TOPIC, 0] == before.kafka[LINES_TOPIC, 0] + new_lines
        assert held.bronze[LINES_TOPIC, 0] == before.bronze[LINES_TOPIC, 0]
        # The transaction that the run names wrote lines, and is the first one in commit order that did.
        named = int(output.split("events of source transaction ")[1].split()[0])
        markers = catalog.load_table(NAMES.bronze_events).scan(
            f"source_table = '_transaction' AND op = 'END' AND lsn > {cursor}"
        )
        in_commit_order = sorted(markers.to_arrow().to_pylist(), key=lambda row: row["lsn"])
        with connect(lake_stack.source, RUN) as conn:
            with_lines = {
                row[0]
                for row in conn.execute(
                    "SELECT DISTINCT xmin::text::bigint FROM journal_lines WHERE id <> ALL(%s)",
                    (before.silver[NAMES.silver_lines],),
                )
            }
        assert named == next(
            row["source_tx_id"] for row in in_commit_order if row["source_tx_id"] in with_lines
        )

        # More traffic, and the writer is killed in the middle of it.
        write_traffic(lake_stack)
        writer.process.kill()
        writer.process.wait(TIMEOUT_SECONDS)

    # The usual writer is back. It reads from the table how far each topic is.
    output = ledgerlake(lake_stack, "run")
    assert "published" in output
    after = assert_bronze_is_kafka(lake_stack, catalog)
    show(f"after the writer was killed and the usual one took over: {output.strip()}", after)
    assert after.kafka[LINES_TOPIC, 0] > held.kafka[LINES_TOPIC, 0]
    assert_silver_equals_source(lake_stack, catalog)
    assert after.source["journal_lines"] > held.source["journal_lines"]
    assert len(after.silver[NAMES.silver_lines]) == after.source["journal_lines"]
    # One run since, with its two records. The run that gave up left none, and its checkpoint was passed.
    new = after.records[len(before.records) :]
    assert [record["state"] for record in new] == ["publishing", "complete"]
    assert len({record["run_id"] for record in new}) == 1
    assert new[-1]["cursor_lsn"] > cursor
    assert after.source["source_checkpoints"] == before.source["source_checkpoints"] + 2


def test_the_usual_writer_comes_back_while_the_other_one_still_runs(
    lake_stack: StackSettings, tmp_path: Path
) -> None:
    catalog = connect_catalog(lake_stack.lake)
    write_traffic(lake_stack)
    assert "published" in ledgerlake(lake_stack, "run")
    before = assert_bronze_is_kafka(lake_stack, catalog)

    container(lake_stack, "stop")
    with writer_without_the_lines(lake_stack, tmp_path) as writer:
        assert writer.starting_offsets()[f"{LINES_TOPIC}/0"] == before.kafka[LINES_TOPIC, 0]
        container(lake_stack, "up", "-d")
        assert writer.is_running(), writer.output()

        # Both read this traffic. Whichever commits first, bronze must get all of it, once.
        write_traffic(lake_stack)
        assert "published" in ledgerlake(lake_stack, "run")
        both = assert_bronze_is_kafka(lake_stack, catalog)
        assert both.kafka[LINES_TOPIC, 0] > before.kafka[LINES_TOPIC, 0]

        # The lines of that traffic are in bronze, so the usual writer has committed since the other
        # one started. That one now holds an older state of the table. Its next commit must be
        # refused, and it must end: on this traffic at the latest.
        write_traffic(lake_stack)
        deadline = time.monotonic() + TIMEOUT_SECONDS
        while writer.is_running():
            assert time.monotonic() < deadline, f"the writer with the older state goes on:\n{writer.output()}"
            time.sleep(POLL_SECONDS)
        assert writer.process.returncode == 1, writer.output()
        assert "CommitFailedException" in writer.output()
        last_line = writer.output().strip().splitlines()[-1]
        print(f"\nthe writer without the lines ended by itself:\n  {last_line[:200]}")

    assert "published" in ledgerlake(lake_stack, "run")
    after = assert_bronze_is_kafka(lake_stack, catalog)
    show("after both writers had run at once", after)
    assert after.kafka[LINES_TOPIC, 0] > both.kafka[LINES_TOPIC, 0]
    assert_silver_equals_source(lake_stack, catalog)
