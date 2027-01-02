"""Scenario 6 of SPEC.md: the journal lines arrive after everything else.
Expected: the run exits non-zero after its timeout, names the first incomplete source transaction and
leaves no run record; `main` unchanged. Once the lines have arrived, the next run publishes everything,
and no (topic, partition, offset) is in bronze twice or missing."""

from __future__ import annotations

import json
import threading
from collections.abc import Iterator
from contextlib import contextmanager

from pyiceberg.catalog import Catalog

from lake import stack
from lake.applier.run_records import latest_cursor, records
from lake.bronze import progress
from lake.bronze.writer import BronzeWriter
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.tables import LakeNames
from lake.topics import TOPICS
from tests.integration.lakes import main_snapshots
from tests.integration.pipeline import (
    assert_silver_equals_source,
    ledgerlake,
    offsets_in_bronze,
    wait_until_bronze_has_every_message,
)
from tests.scenarios.faults import write_traffic

NAMES = LakeNames()
LINES_TOPIC = "ledger.public.journal_lines"
THE_OTHER_TOPICS = tuple(topic for topic in TOPICS if topic != LINES_TOPIC)


@contextmanager
def writer_without_the_lines(settings: StackSettings, catalog: Catalog) -> Iterator[None]:
    """The ordinary writer with four topics in place of five, where the container was. It works in a
    thread beside the test, because the checkpoint of the run has to arrive through it.

    Only after a full writer has committed: a first commit without the lines topic would store no offset
    for it, and the full writer would refuse to start."""
    stack.compose(settings, "--profile", "capture", "stop", "bronze-writer")
    try:
        writer = BronzeWriter(settings.lake.kafka_bootstrap, catalog, topics=THE_OTHER_TOPICS)
        stopping = threading.Event()
        errors: list[BaseException] = []

        def write() -> None:
            try:
                while not stopping.is_set():
                    writer.write_batch()
            except BaseException as error:  # a thread would only print it, and the test would go on
                errors.append(error)
            finally:
                writer.close()

        thread = threading.Thread(target=write)
        thread.start()
        try:
            yield
        finally:
            stopping.set()
            thread.join()
        assert errors == []
    finally:
        # Also if something went wrong: the tests after this one need the writer.
        stack.compose(settings, "--profile", "capture", "up", "-d", "bronze-writer")


def first_transaction_with_lines(catalog: Catalog, cursor: int) -> int:
    """The first source transaction after the cursor that wrote a journal line, by what the END markers
    say about each table."""
    found = catalog.load_table(NAMES.bronze_events).scan(
        f"source_table = '_transaction' AND op = 'END' AND lsn > {cursor}"
    )
    for row in sorted(found.to_arrow().to_pylist(), key=lambda row: row["lsn"]):
        tables = {table["data_collection"] for table in json.loads(row["after"])["data_collections"]}
        if "public.journal_lines" in tables:
            return int(row["source_tx_id"])
    raise AssertionError("no source transaction has a journal line")


def test_a_run_waits_for_lines_that_are_late_and_publishes_nothing_without_them(
    lake_stack: StackSettings,
) -> None:
    catalog = connect_catalog(lake_stack.lake)
    write_traffic(lake_stack)
    ledgerlake(lake_stack, "run")
    wait_until_bronze_has_every_message(lake_stack, catalog)
    cursor = latest_cursor(catalog, NAMES)
    before = main_snapshots(catalog, NAMES)
    records_before = records(catalog, NAMES)
    lines_before = offsets_in_bronze(catalog)[LINES_TOPIC, 0]

    with writer_without_the_lines(lake_stack, catalog):
        write_traffic(lake_stack)
        progress.wait_until_bronze_has_every_message(
            lake_stack.lake.kafka_bootstrap, catalog, THE_OTHER_TOPICS
        )
        output = ledgerlake(lake_stack, "run", "--checkpoint-timeout", "15", exit_code=1)

        incomplete = first_transaction_with_lines(catalog, cursor)
        assert "is not in bronze after 15 s" in output
        assert f"events of source transaction {incomplete} are missing" in output
        assert offsets_in_bronze(catalog)[LINES_TOPIC, 0] == lines_before
        assert records(catalog, NAMES) == records_before
        assert main_snapshots(catalog, NAMES) == before
        for table in NAMES.silver:
            assert set(catalog.load_table(table).metadata.refs) == {"main"}, "the run wrote to silver"

    # The usual writer reads from the table how far the lines are, and catches up.
    wait_until_bronze_has_every_message(lake_stack, catalog)
    assert "published" in ledgerlake(lake_stack, "run")
    assert_silver_equals_source(lake_stack, catalog)
    assert main_snapshots(catalog, NAMES) != before
    found = offsets_in_bronze(catalog)
    assert found.keys() == {(topic, 0) for topic in TOPICS}
    assert len(found[LINES_TOPIC, 0]) > len(lines_before)
    for partition, offsets in found.items():
        # Every offset once: no duplicate, and no gap either.
        assert offsets == list(range(len(offsets))), partition
