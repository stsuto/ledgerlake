"""The parts of the bronze writer that need no Kafka and no lake."""

from __future__ import annotations

import json
import signal
from collections.abc import Iterator
from typing import cast

import pytest
from pyiceberg.exceptions import CommitStateUnknownException
from pyiceberg.table.snapshots import Snapshot

from lake.bronze.writer import OFFSETS_PROPERTY, BronzeWriter, next_offsets, run, starting_offsets

PARTITIONS = [("a", 0), ("b", 0)]


def snapshot(rows: int, offsets: dict[str, int] | None) -> Snapshot:
    properties = {"total-records": str(rows)}
    if offsets is not None:
        properties[OFFSETS_PROPERTY] = json.dumps(offsets)
    return Snapshot.model_validate(
        {
            "snapshot-id": 1,
            "timestamp-ms": 0,
            "manifest-list": "none",
            "summary": {"operation": "append", **properties},
        }
    )


@pytest.mark.parametrize("latest", [None, snapshot(0, None)], ids=["no snapshot", "a snapshot without rows"])
def test_an_empty_table_starts_at_the_beginning(latest: Snapshot | None) -> None:
    assert starting_offsets(latest, PARTITIONS) == {"a/0": 0, "b/0": 0}


def test_the_stored_offsets_are_used() -> None:
    assert starting_offsets(snapshot(10, {"a/0": 7, "b/0": 3}), PARTITIONS) == {"a/0": 7, "b/0": 3}


@pytest.mark.parametrize(
    ("stored", "named"),
    [(None, "a/0, b/0"), ({"a/0": 7}, "b/0")],
    ids=["no offsets", "one partition missing"],
)
def test_a_table_with_rows_needs_every_offset(stored: dict[str, int] | None, named: str) -> None:
    with pytest.raises(SystemExit, match=f"stores no offset for {named}$"):
        starting_offsets(snapshot(10, stored), PARTITIONS)


def test_a_partition_without_new_messages_keeps_its_offset() -> None:
    rows = [{"topic": "a", "partition": 0, "offset": offset} for offset in (7, 8)]
    assert next_offsets({"a/0": 7, "b/0": 3}, rows) == {"a/0": 9, "b/0": 3}


@pytest.fixture
def _signal_handlers() -> Iterator[None]:
    """`run` replaces the handlers of the test process; put them back."""
    before = {number: signal.getsignal(number) for number in (signal.SIGTERM, signal.SIGINT)}
    yield
    for number, handler in before.items():
        signal.signal(number, handler)


class SignalledWriter:
    """Receives a signal in the middle of its second batch."""

    def __init__(self, number: signal.Signals) -> None:
        self.number = number
        self.offsets: dict[str, int] = {}
        self.events: list[str] = []

    def write_batch(self) -> int:
        self.events.append("begin")
        if self.events.count("begin") == 2:
            signal.raise_signal(self.number)
        self.events.append("end")
        return 1

    def close(self) -> None:
        self.events.append("close")


@pytest.mark.usefixtures("_signal_handlers")
@pytest.mark.parametrize("number", [signal.SIGTERM, signal.SIGINT])
def test_a_signal_ends_the_loop_after_the_batch_in_progress(number: signal.Signals) -> None:
    writer = SignalledWriter(number)
    run(cast(BronzeWriter, writer))
    assert writer.events == ["begin", "end", "begin", "end", "close"]


class FailingWriter(SignalledWriter):
    """Its first commit fails. The signal in the second batch is there to end a loop that goes on."""

    def write_batch(self) -> int:
        super().write_batch()
        raise CommitStateUnknownException("no response")


@pytest.mark.usefixtures("_signal_handlers")
def test_a_commit_error_ends_the_loop() -> None:
    writer = FailingWriter(signal.SIGTERM)
    with pytest.raises(CommitStateUnknownException):
        run(cast(BronzeWriter, writer))
    assert writer.events == ["begin", "end", "close"]
