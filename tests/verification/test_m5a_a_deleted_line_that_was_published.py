"""Milestone 5a, the verifier's evidence row: "on the real pipeline, with Postgres, silver, the run
records and bronze before and after: a line deleted that an earlier run had published, blocked,
resolved and published".

What the builder's scenario 9 leaves out is scenario 1 at the same time: the delete is delivered a
second time while it blocks the run, and a third time after it is in quarantine. A delete counts minus
one in what S1 expects of silver. Counted twice, S1 would expect one line more than silver has, and
would block every run from then on, with no failing check that `resolve` can clear.

Only the three messages of the delete are sent again, read from Kafka at the positions that bronze
names for them. Sending every topic again, as `dev fault redelivery` does, would double what every later
test on this stack has to read.

On `fault_stack`: a quarantine cannot be undone. The entry is one of `delete-line`, with its key, and
the line that goes is its first, which is how the other tests on that stack know it.
"""

from __future__ import annotations

import json
from typing import Any

from confluent_kafka import Consumer, Producer, TopicPartition
from pyiceberg.catalog import Catalog

from lake import demo
from lake.applier.run_records import records
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from source.connection import APP, RUN, connect
from source.seeder import faults
from source.seeder.posting import load_platform_accounts
from tests.integration.lakes import main_snapshots, published
from tests.integration.pipeline import ledgerlake, offsets_in_bronze, wait_until_bronze_has_every_message
from tests.scenarios.faults import (
    NAMES,
    assert_silver_is_the_source_without,
    degraded_accounts,
    failed_checks,
    quarantined_entries,
    report_of,
    write_traffic,
)

Row = dict[str, Any]
LINE_COLUMNS = ("id", "entry_id", "line_no", "account_id", "side", "amount_minor")


def lines_in_source(settings: StackSettings, entry_id: str) -> list[Row]:
    with connect(settings.source, RUN) as conn:
        rows = conn.execute(
            f"SELECT {', '.join(LINE_COLUMNS)} FROM journal_lines WHERE entry_id = %s ORDER BY id".encode(),
            (entry_id,),
        ).fetchall()
    return [dict(zip(LINE_COLUMNS, (row[0], str(row[1]), *row[2:]), strict=True)) for row in rows]


def count_in_source(settings: StackSettings) -> int:
    with connect(settings.source, RUN) as conn:
        row = conn.execute("SELECT count(*) FROM journal_lines").fetchone()
    assert row is not None
    return int(row[0])


def lines_in_silver(catalog: Catalog, entry_id: str) -> list[Row]:
    return [row for row in published(catalog, NAMES.silver_lines) if row["entry_id"] == entry_id]


def deletes_in_bronze(catalog: Catalog, line_id: int) -> list[Row]:
    """Every row of bronze that is a delete of this line, in the order of its position in Kafka."""
    rows = catalog.load_table(NAMES.bronze_events).scan("op = 'd'").to_arrow().to_pylist()
    found = [row for row in rows if json.loads(row["before"])["id"] == line_id]
    return sorted(found, key=lambda row: row["offset"])


def show(title: str, settings: StackSettings, catalog: Catalog, entry_id: str, line_id: int | None) -> None:
    """For a person who runs this with `-s`: the entry's lines at each place, and the latest run record."""
    record = records(catalog, NAMES)[-1]
    in_bronze = [] if line_id is None else deletes_in_bronze(catalog, line_id)
    print(f"\n{title}")
    print(f"  Postgres    lines {[line['id'] for line in lines_in_source(settings, entry_id)]}")
    print(f"  silver      lines {[line['id'] for line in lines_in_silver(catalog, entry_id)]}")
    print(f"  main        {main_snapshots(catalog, NAMES)}")
    print(
        f"  run record  {record['state']}, failed {failed_checks(record)}, "
        f"quarantined {record['quarantined_source_txs']}, degraded {record['degraded_accounts']}"
    )
    print(f"  bronze      deletes of the line at {[(row['offset'], row['lsn']) for row in in_bronze]}")


def send_again(settings: StackSettings, catalog: Catalog, source_tx_id: int) -> int:
    """Produce once more every message of one source transaction: its changes and its two markers. A copy
    gets the next position of its topic, as after a restart of Debezium. Returns how many were sent."""
    rows = (
        catalog.load_table(NAMES.bronze_events).scan(f"source_tx_id = {source_tx_id}").to_arrow().to_pylist()
    )
    positions = sorted({(row["topic"], row["partition"], row["offset"]) for row in rows})
    bootstrap = settings.lake.kafka_bootstrap
    producer = Producer({"bootstrap.servers": bootstrap})
    for topic, partition, offset in positions:
        consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": "verifier-sends-again",
                "enable.auto.commit": False,
                "auto.offset.reset": "error",
            }
        )
        try:
            consumer.assign([TopicPartition(topic, partition, offset)])
            [message] = consumer.consume(1, timeout=30)
        finally:
            consumer.close()
        assert message.error() is None, message.error()
        assert (message.topic(), message.partition(), message.offset()) == (topic, partition, offset)
        producer.produce(topic, key=message.key(), value=message.value(), partition=partition)
    assert producer.flush(30) == 0
    return len(positions)


def test_a_published_line_is_deleted_and_the_delete_is_delivered_three_times(
    fault_stack: StackSettings,
) -> None:
    catalog = connect_catalog(fault_stack.lake)
    write_traffic(fault_stack)
    ledgerlake(fault_stack, "run")

    # A sound entry between two new merchants, and a run that publishes it.
    with connect(fault_stack.source, APP) as app:
        platform = load_platform_accounts(app)["EUR"]
        debit_account = faults.open_fault_merchant(app, platform, 10_000)
        credit_account = faults.open_fault_merchant(app, platform, 10_000)
        entry = faults.post_balanced_entry(app, faults.DELETE_LINE, "EUR", debit_account, credit_account, 400)
    entry_id = str(entry)
    assert "published" in ledgerlake(fault_stack, "run")
    wait_until_bronze_has_every_message(fault_stack, catalog)
    both_lines = lines_in_source(fault_stack, entry_id)
    assert [line["line_no"] for line in both_lines] == [1, 2]
    assert lines_in_silver(catalog, entry_id) == both_lines
    degraded_before = degraded_accounts(catalog)
    assert not {debit_account, credit_account} & degraded_before
    published_record = records(catalog, NAMES)[-1]
    before = main_snapshots(catalog, NAMES)
    resolutions_before = catalog.load_table(NAMES.resolutions).current_snapshot()
    source_count = count_in_source(fault_stack)
    silver_count = len(published(catalog, NAMES.silver_lines))
    show("the entry is published", fault_stack, catalog, entry_id, None)

    # The delete, in a transaction of its own, and some traffic after it.
    with connect(fault_stack.source, fault_stack.source.superuser) as superuser:
        line_id = faults.delete_line(superuser, entry)
    deleted, kept = both_lines
    assert deleted["id"] == line_id
    assert lines_in_source(fault_stack, entry_id) == [kept]
    assert count_in_source(fault_stack) == source_count - 1
    write_traffic(fault_stack)

    output = ledgerlake(fault_stack, "run", exit_code=1)
    record = records(catalog, NAMES)[-1]
    assert (record["state"], failed_checks(record)) == ("blocked", ["C4"])
    assert record["cursor_lsn"] == published_record["cursor_lsn"]
    assert main_snapshots(catalog, NAMES) == before
    report = report_of(output)
    [check] = report["failed_checks"]
    assert check["check"] == "C4"
    assert check["resolvable"]
    [offending] = check["offending"]
    assert offending["row"]["problem"] == "op d is not allowed on journal_lines"
    [suspect] = report["source_transactions_to_look_at"]
    source_tx = suspect["source_tx_id"]
    # Bronze has the delete once, with the whole line as it was: the line that silver has.
    [event] = deletes_in_bronze(catalog, line_id)
    show(f"line {line_id} is deleted, and the run is blocked", fault_stack, catalog, entry_id, line_id)
    assert (event["source_table"], event["source_tx_id"], event["after"]) == (
        "journal_lines",
        source_tx,
        None,
    )
    assert json.loads(event["before"]) == deleted

    # The same three messages a second time, while the delete waits.
    assert send_again(fault_stack, catalog, source_tx) == 3
    wait_until_bronze_has_every_message(fault_stack, catalog)
    assert len(deletes_in_bronze(catalog, line_id)) == 2
    output = ledgerlake(fault_stack, "run", exit_code=1)
    record = records(catalog, NAMES)[-1]
    assert (record["state"], failed_checks(record)) == ("blocked", ["C4"])
    [check] = report_of(output)["failed_checks"]
    assert len(check["offending"]) == 1  # one change, although bronze has it twice
    assert main_snapshots(catalog, NAMES) == before
    show(
        "the delete was delivered again, and the run is blocked again",
        fault_stack,
        catalog,
        entry_id,
        line_id,
    )

    # A person looks, and then clears it. Neither changes silver.
    clear = ("resolve", "--source-tx", str(source_tx), "--reason", "the verifier")
    output = ledgerlake(fault_stack, *clear)
    assert "Nothing was written" in output
    assert [line.split() for line in output.splitlines() if line.startswith("  journal_lines")] == [
        ["journal_lines", "d", "1"]
    ]
    assert catalog.load_table(NAMES.resolutions).current_snapshot() == resolutions_before
    ledgerlake(fault_stack, *clear, "--yes")
    assert main_snapshots(catalog, NAMES) == before
    assert lines_in_silver(catalog, entry_id) == both_lines

    output = ledgerlake(fault_stack, "run")
    assert f"quarantined source transaction {source_tx} (resolve): the verifier" in output
    show(
        f"after resolve, the run published ({source_tx} is the delete)",
        fault_stack,
        catalog,
        entry_id,
        line_id,
    )
    record = records(catalog, NAMES)[-1]
    assert (record["state"], failed_checks(record)) == ("complete", [])
    assert json.loads(record["check_results"])["S1"] == []  # it ran, and passed
    assert json.loads(record["quarantined_source_txs"]) == [source_tx]
    assert record["cursor_lsn"] > published_record["cursor_lsn"]
    assert main_snapshots(catalog, NAMES) != before
    # Silver has kept the line that the source has lost, and only the account of that line is degraded.
    assert lines_in_source(fault_stack, entry_id) == [kept]
    assert lines_in_silver(catalog, entry_id) == both_lines
    assert degraded_accounts(catalog) == degraded_before | {debit_account}
    new_in_source = count_in_source(fault_stack) - (source_count - 1)
    assert new_in_source > 0
    assert len(published(catalog, NAMES.silver_lines)) == silver_count + new_in_source
    # In quarantine the delete is there once.
    rejected = catalog.load_table(NAMES.rejected_events).scan().to_arrow().to_pylist()
    [kept_out] = [row for row in rejected if row["run_id"] == record["run_id"]]
    assert (kept_out["source_tx_id"], kept_out["rejected_by"], kept_out["source_table"], kept_out["op"]) == (
        source_tx,
        "resolve",
        "journal_lines",
        "d",
    )
    assert json.loads(kept_out["before"]) == deleted
    assert_silver_is_the_source_without(
        fault_stack, catalog, quarantined_entries(fault_stack), degraded_accounts(catalog)
    )
    demo.silver_is_the_source(fault_stack, catalog)

    # A third time, after it. The cursor is past the delete, and its marker must not bring it back.
    assert send_again(fault_stack, catalog, source_tx) == 6
    wait_until_bronze_has_every_message(fault_stack, catalog)
    assert len(deletes_in_bronze(catalog, line_id)) == 4
    assert "published, 1 source transactions" in ledgerlake(fault_stack, "run")
    show(
        "the delete was delivered a third time, and the run published",
        fault_stack,
        catalog,
        entry_id,
        line_id,
    )
    later = records(catalog, NAMES)[-1]
    assert (later["state"], failed_checks(later)) == ("complete", [])
    assert json.loads(later["quarantined_source_txs"]) == []
    assert later["degraded_accounts"] == record["degraded_accounts"]

    # And with new traffic. Bronze has every position once: no copy was dropped, none was added.
    write_traffic(fault_stack)
    ledgerlake(fault_stack, "run")
    last = records(catalog, NAMES)[-1]
    assert (last["state"], failed_checks(last)) == ("complete", [])
    assert lines_in_silver(catalog, entry_id) == both_lines
    assert_silver_is_the_source_without(
        fault_stack, catalog, quarantined_entries(fault_stack), degraded_accounts(catalog)
    )
    for partition, offsets in offsets_in_bronze(catalog).items():
        assert offsets == list(range(len(offsets))), partition
