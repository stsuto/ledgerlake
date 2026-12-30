"""Milestone 2: failures of the capture side that the builder's tests do not provoke.

Scenario 2 stops the bronze writer at its crash point while nothing else goes wrong. Here Debezium
itself is killed in the middle of one large source transaction, and the bronze writer is told to
stop while it is still starting. Both run on the real pipeline of the test stack and leave it as
they found it.

Neither moment is met by being quick. In its first version, the kill had about a second to land
before Debezium had sent the whole transaction, and on a busy machine it came too late: the test
failed, and left Debezium stopped for every test after it. Now each test first makes the moment
last: Debezium gets a tenth of a processor, so that the transaction takes it many seconds, and the
writer cannot finish starting while the catalog is paused. Whatever happens in between, Debezium,
the catalog and the writer run again when the test ends.
"""

from __future__ import annotations

import json
import subprocess
import time
import uuid
from collections import Counter
from typing import Any

from confluent_kafka import Consumer, TopicPartition
from pyiceberg.catalog import Catalog

from lake import stack
from lake.applier.run import Outcome, run
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from lake.topics import PREFIX
from source.connection import APP, connect
from tests.integration.pipeline import assert_silver_equals_source, wait_until_in_bronze, write_sentinel

TIMEOUT_SECONDS = 120.0
WRITER = "bronze-writer"
CATALOG = "lakekeeper"
LINES_TOPIC = TopicPartition(f"{PREFIX}.public.journal_lines", 0)
# Entries in the one transaction. Each is three events: one for the entry and two for its lines.
ENTRIES = 6000
# How much of one processor Debezium gets while it sends the transaction, in microseconds of each
# 100 milliseconds: a tenth. At full speed it sends the 18,000 events in about two seconds, and a
# `docker kill` that takes one second too long comes after the last of them. With a tenth, the
# lines alone take it some twenty seconds, and longer on a busy machine, never shorter.
CPU_PERIOD, SLOW, UNLIMITED = "100000", "10000", "-1"
# The entries come first, and take a slowed Debezium about as long as the lines.
FIRST_LINE_SECONDS = 600.0


def post_many_entries_in_one_transaction(settings: StackSettings, entries: int) -> None:
    """Balanced entries of one unit each, from BANK_CASH to PROCESSOR_RECEIVABLE in EUR, as the
    seeder's role and in the seeder's order: entries, lines, counters. One commit."""
    key = f"verify:{uuid.uuid4().hex[:8]}:"
    platform = "currency = 'EUR' AND merchant_id IS NULL"
    with connect(settings.source, APP) as conn:
        conn.execute(f"SELECT id FROM accounts WHERE {platform} ORDER BY id FOR UPDATE".encode())
        conn.execute(
            "INSERT INTO journal_entries (id, entry_type, business_key, currency, created_at) "
            "SELECT gen_random_uuid(), 'SETTLEMENT', %s || n, 'EUR', now() FROM generate_series(1, %s) AS n",
            (key, entries),
        )
        conn.execute(
            "INSERT INTO journal_lines (entry_id, line_no, account_id, side, amount_minor) "
            "SELECT e.id, s.line_no, a.id, s.side, 1 FROM journal_entries e "
            "CROSS JOIN (VALUES (1, 'DEBIT', 'BANK_CASH'), (2, 'CREDIT', 'PROCESSOR_RECEIVABLE')) "
            "AS s (line_no, side, code) "
            "JOIN accounts a ON a.code = s.code AND a.currency = 'EUR' AND a.merchant_id IS NULL "
            "WHERE e.business_key LIKE %s",
            (key + "%",),
        )
        for code, change in (("BANK_CASH", entries), ("PROCESSOR_RECEIVABLE", -entries)):
            conn.execute(
                "UPDATE accounts SET balance_minor = balance_minor + %s, version = version + 1 "
                f"WHERE code = %s AND {platform}".encode(),
                (change, code),
            )


def lines_in_kafka(consumer: Consumer) -> int:
    _, end = consumer.get_watermark_offsets(LINES_TOPIC, timeout=TIMEOUT_SECONDS, cached=False)
    return int(end)


def bronze_events(catalog: Catalog) -> list[dict[str, Any]]:
    fields = ("topic", "partition", "offset", "source_table", "key", "lsn")
    rows: list[dict[str, Any]] = (
        catalog.load_table(LakeNames().bronze_events).scan(selected_fields=fields).to_arrow().to_pylist()
    )
    return rows


def container_of(settings: StackSettings, service: str) -> str:
    """The container of a service of the stack, running or not."""
    container = stack.compose(settings, "--profile", "capture", "ps", "--all", "--quiet", service).strip()
    assert container, f"the stack has no container for {service}"
    return container


def docker(*args: str) -> str:
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout.strip()


def test_debezium_killed_in_the_middle_of_a_source_transaction_costs_silver_nothing(
    lake_stack: StackSettings,
) -> None:
    catalog = connect_catalog(lake_stack.lake)
    debezium = container_of(lake_stack, "debezium")
    # Only asks Kafka where the topic ends; it reads no message and joins no group.
    consumer = Consumer({"bootstrap.servers": lake_stack.lake.kafka_bootstrap, "group.id": "verify-watch"})
    try:
        before = lines_in_kafka(consumer)
        # From here on Debezium is slow, so the kill below has many seconds to land in, and not one.
        docker("update", "--cpu-period", CPU_PERIOD, "--cpu-quota", SLOW, debezium)
        post_many_entries_in_one_transaction(lake_stack, ENTRIES)
        # Wait for a state Kafka reports: the first lines of the transaction have arrived.
        deadline = time.monotonic() + FIRST_LINE_SECONDS
        while lines_in_kafka(consumer) == before:
            assert time.monotonic() < deadline, "no line of the transaction reached Kafka"
        # Fails if Debezium is not running: then it was not this kill that ended it.
        docker("kill", debezium)
        at_the_kill = lines_in_kafka(consumer) - before
    finally:
        consumer.close()
        # Also if something above went wrong: full speed again, and a Debezium that reads. This is
        # what `dev up` does in step 7; it waits until Debezium reads from the slot. Nothing here
        # has touched what Debezium and the writer depend on, so Compose finds it healthy.
        try:
            docker("update", "--cpu-quota", UNLIMITED, debezium)
        finally:
            stack.start_capture(lake_stack, stack.DEBEZIUM_CONFIG)
    assert 0 < at_the_kill < 2 * ENTRIES, "Debezium was not killed in the middle of the transaction"

    wait_until_in_bronze(catalog, write_sentinel(lake_stack))

    events = bronze_events(catalog)
    positions = Counter((event["topic"], event["partition"], event["offset"]) for event in events)
    assert max(positions.values()) == 1, "a position of Kafka is in bronze twice"
    # Bronze may now hold a change of the source twice: Debezium sends again what it had sent
    # since it last saved its position. Silver may not, and the run must still find the
    # transaction complete.
    result = run(catalog, LakeNames())
    assert result.outcome is Outcome.PUBLISHED, result.reason
    assert_silver_equals_source(lake_stack, catalog)


def writer_state(settings: StackSettings) -> dict[str, Any]:
    state: dict[str, Any] = json.loads(
        stack.compose(settings, "--profile", "capture", "ps", "--all", "--format", "json", WRITER)
    )
    return state


def writer_starts(settings: StackSettings) -> int:
    """How many times the container's process has got as far as its first poll. The log of a
    container outlives its restarts, so the line itself says nothing about the process of now."""
    return stack.compose(settings, "--profile", "capture", "logs", WRITER).count("bronze writer: starting at")


def wait_until_healthy(container: str) -> None:
    """Wait for a state that Docker reports: the container's health check has passed."""
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while (health := docker("inspect", "--format", "{{.State.Health.Status}}", container)) != "healthy":
        assert time.monotonic() < deadline, f"{container} is {health} and did not become healthy"


def wait_until_the_writer_has_started(settings: StackSettings, starts_before: int) -> None:
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while writer_starts(settings) <= starts_before:
        assert time.monotonic() < deadline, "the writer did not start again"


def test_a_stop_while_the_writer_is_starting_is_not_lost(lake_stack: StackSettings) -> None:
    """`docker stop` sends SIGTERM once. Process 1 of a container ignores a signal it has no
    handler for, so a writer that installs its handler late never hears of the stop, and Docker
    kills it when the grace period is over: exit code 137, which is what a crash looks like.

    The writer loads its table from the catalog before it does anything else. While the catalog is
    paused, it cannot get past that, so the stop finds it starting however long the stop takes."""
    writer, catalog = container_of(lake_stack, WRITER), container_of(lake_stack, CATALOG)
    stack.compose(lake_stack, "--profile", "capture", "stop", WRITER)
    starts = writer_starts(lake_stack)
    try:
        docker("pause", catalog)
        # `docker start` and not `docker compose start`, which looks at the catalog first, and
        # refuses: Docker calls a paused container unhealthy.
        docker("start", writer)
        stopping = time.monotonic()
        stack.compose(lake_stack, "--profile", "capture", "stop", WRITER)
        took = time.monotonic() - stopping

        assert writer_starts(lake_stack) == starts, "the writer had finished starting before the stop"
        state = writer_state(lake_stack)
        assert state["State"] == "exited"
        assert state["ExitCode"] != 137, f"Docker had to kill the writer, after {took:.0f} s"
    finally:
        # Leave the stack as it was found, whatever happened above: a catalog that is healthy, and
        # a writer that runs.
        try:
            if docker("inspect", "--format", "{{.State.Paused}}", catalog) == "true":
                docker("unpause", catalog)
            # Docker calls a container unhealthy from the moment it is paused, and goes on saying so
            # after the unpause, until the next health check has passed. A `docker compose` command
            # that comes in between does not wait, it refuses: "dependency failed to start". That
            # is how the first version of this cleanup left the stack without a writer.
            wait_until_healthy(catalog)
        finally:
            starts = writer_starts(lake_stack)  # the process that was stopped may have got that far
            # Without Compose and its look at the catalog: the writer has to run again in any case.
            docker("start", writer)
            wait_until_the_writer_has_started(lake_stack, starts)
