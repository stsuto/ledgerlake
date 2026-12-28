"""Milestone 2: failures of the capture side that the builder's tests do not provoke.

Scenario 2 stops the bronze writer at its crash point while nothing else goes wrong. Here Debezium
itself is killed in the middle of one large source transaction, and the bronze writer is told to
stop while it is still starting. Both run on the real pipeline of the test stack and leave it as
they found it.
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
LINES_TOPIC = TopicPartition(f"{PREFIX}.public.journal_lines", 0)
# Entries in the one transaction. Each is three events, and Debezium sends some ten thousand
# events a second, so this many leave time to kill it before the last one is sent.
ENTRIES = 6000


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


def test_debezium_killed_in_the_middle_of_a_source_transaction_costs_silver_nothing(
    lake_stack: StackSettings,
) -> None:
    catalog = connect_catalog(lake_stack.lake)
    debezium = stack.compose(lake_stack, "--profile", "capture", "ps", "--quiet", "debezium").strip()
    assert debezium
    # Only asks Kafka where the topic ends; it reads no message and joins no group.
    consumer = Consumer({"bootstrap.servers": lake_stack.lake.kafka_bootstrap, "group.id": "verify-watch"})
    before = lines_in_kafka(consumer)

    post_many_entries_in_one_transaction(lake_stack, ENTRIES)
    # Wait for a state Kafka reports: the first lines of the transaction have arrived.
    deadline = time.monotonic() + TIMEOUT_SECONDS
    while lines_in_kafka(consumer) == before:
        assert time.monotonic() < deadline, "no line of the transaction reached Kafka"
    # `docker kill` and not `docker compose kill`: it is faster, and every millisecond counts.
    subprocess.run(["docker", "kill", debezium], check=True, capture_output=True)
    at_the_kill = lines_in_kafka(consumer) - before
    consumer.close()
    assert 0 < at_the_kill < 2 * ENTRIES, "Debezium was not killed in the middle of the transaction"

    # What `dev up` does in step 7. It waits until Debezium reads from the slot again.
    stack.start_capture(lake_stack, stack.DEBEZIUM_CONFIG)
    wait_until_in_bronze(catalog, write_sentinel(lake_stack))

    events = bronze_events(catalog)
    positions = Counter((event["topic"], event["partition"], event["offset"]) for event in events)
    assert max(positions.values()) == 1, "a position of Kafka is in bronze twice"
    # Bronze may now hold a change of the source twice: Postgres sends the whole transaction
    # again. Silver may not, and the run must still find the transaction complete.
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


def test_a_stop_while_the_writer_is_starting_is_not_lost(lake_stack: StackSettings) -> None:
    """`docker stop` sends SIGTERM once. Process 1 of a container ignores a signal it has no
    handler for, so a writer that installs its handler late never hears of the stop, and Docker
    kills it when the grace period is over: exit code 137, which is what a crash looks like."""
    stack.compose(lake_stack, "--profile", "capture", "stop", WRITER)
    try:
        stack.compose(lake_stack, "--profile", "capture", "start", WRITER)
        stopping = time.monotonic()
        stack.compose(lake_stack, "--profile", "capture", "stop", WRITER)
        took = time.monotonic() - stopping

        state = writer_state(lake_stack)
        assert state["State"] == "exited"
        assert state["ExitCode"] != 137, f"Docker had to kill the writer, after {took:.0f} s"
    finally:
        # Leave the stack with a writer that runs, and wait until this one says so.
        starts = writer_starts(lake_stack)  # the process that was stopped may have got that far
        stack.compose(lake_stack, "--profile", "capture", "start", WRITER)
        deadline = time.monotonic() + TIMEOUT_SECONDS
        while writer_starts(lake_stack) <= starts:
            assert time.monotonic() < deadline, "the writer did not start again"
