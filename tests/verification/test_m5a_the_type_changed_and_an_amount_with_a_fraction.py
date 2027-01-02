"""Milestone 5a, the verifier's evidence row: "on the real pipeline, with Postgres, silver, the run
records and bronze before and after: the type of `amount_minor` changed and put back, with the entry of
the fault in quarantine on C2 and no `journal_lines` event from the type changes themselves".

Two things that the builder's scenario 8 leaves out.

1. "No event from the type changes themselves" is measured here where an event would first be: at the
   end of the lines topic in Kafka, asked of the broker. First the type is changed and put back with
   nothing written in between, and the topic must not grow at all. Then, through the whole fault, it
   must grow by exactly the number of lines that Postgres has gained. Scenario 8 looks at bronze, and
   drops rows with the same key and position before it counts.
2. An amount with a fraction. Whoever turns `amount_minor` into a decimal wants to write `100.50`.
   When this test was written, ADR-0017 said that this was not covered: Postgres rounds the amount
   when the type is put back, and "nothing shows that S1 would round the text in the same way". If it
   did not, S1 would fail in every later run, alone, and `resolve` cannot clear S1 alone. So an entry
   with `100.50` on both sides is written here while the type is changed, by the seeder's role in an
   ordinary session. The ADR now names this test. Other fractions are not tried.

On `fault_stack`: a quarantine cannot be undone. The key of the entry starts with `fault:`, which is how
the other tests on that stack know the entries that are in quarantine. This file is the last one on
that stack, by its name: if S1 did fail, the stack would be blocked for good.
"""

from __future__ import annotations

import json
import uuid
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, TopicPartition
from pyiceberg.catalog import Catalog

from lake.applier.run_records import records
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from source.connection import APP, RUN, connect
from source.seeder import faults
from source.seeder.entries import FAULT_KEY_PREFIX
from source.seeder.money import CREDIT, DEBIT, balance_change
from source.seeder.posting import load_platform_accounts
from tests.integration.lakes import main_snapshots, published
from tests.integration.pipeline import ledgerlake, wait_until_bronze_has_every_message
from tests.scenarios.faults import (
    NAMES,
    accounts_of,
    assert_silver_is_the_source_without,
    degraded_accounts,
    failed_checks,
    quarantined_entries,
    report_of,
    source_tx_of,
    write_traffic,
)

LINES_TOPIC = "ledger.public.journal_lines"
AS_WRITTEN = "100.50"
AS_ROUNDED = 101  # what Postgres makes of it when the column is a bigint again


@dataclass(frozen=True)
class Lines:
    """The journal lines, counted at each place where they are."""

    source: int  # rows in Postgres
    kafka: int  # the end of the lines topic
    bronze: int  # rows in bronze, every copy
    silver: int  # rows on `main`


def count_lines(settings: StackSettings, catalog: Catalog) -> Lines:
    """Asked when the source is quiet: a run has just published, so change capture has delivered
    everything up to its checkpoint, and nothing was written after that."""
    wait_until_bronze_has_every_message(settings, catalog)
    with connect(settings.source, RUN) as conn:
        row = conn.execute("SELECT count(*) FROM journal_lines").fetchone()
    assert row is not None
    consumer = Consumer({"bootstrap.servers": settings.lake.kafka_bootstrap, "group.id": "verifier"})
    try:
        end = consumer.get_watermark_offsets(TopicPartition(LINES_TOPIC, 0), timeout=30)[1]
    finally:
        consumer.close()
    in_bronze = catalog.load_table(NAMES.bronze_events).scan(
        "source_table = 'journal_lines'", selected_fields=("offset",)
    )
    return Lines(
        source=int(row[0]),
        kafka=end,
        bronze=len(in_bronze.to_arrow()),
        silver=len(published(catalog, NAMES.silver_lines)),
    )


def amount_type(settings: StackSettings) -> str:
    with connect(settings.source, RUN) as conn:
        row = conn.execute(
            "SELECT data_type FROM information_schema.columns "
            "WHERE table_name = 'journal_lines' AND column_name = 'amount_minor'"
        ).fetchone()
    assert row is not None
    return str(row[0])


def amounts_of(settings: StackSettings, entry_id: uuid.UUID) -> list[str]:
    with connect(settings.source, RUN) as conn:
        rows = conn.execute(
            "SELECT amount_minor::text FROM journal_lines WHERE entry_id = %s ORDER BY line_no", (entry_id,)
        ).fetchall()
    return [row[0] for row in rows]


def post_an_entry_with_a_fraction(
    settings: StackSettings, debit_account: int, credit_account: int
) -> uuid.UUID:
    """As `ledger_app`, with nothing switched off: the entry, its two lines and the two counters. The
    counters are whole numbers whatever the lines are, and get what the lines will be worth."""
    entry_id = uuid.uuid4()
    with connect(settings.source, APP) as app:
        sides: dict[int, str] = dict(
            app.execute(
                "SELECT id, normal_side FROM accounts WHERE id = ANY(%s) ORDER BY id FOR UPDATE",
                ([debit_account, credit_account],),
            ).fetchall()
        )
        app.execute(
            "INSERT INTO journal_entries (id, entry_type, business_key, currency, created_at) "
            "VALUES (%s, 'CAPTURE', %s, 'EUR', now())",
            (entry_id, f"{FAULT_KEY_PREFIX}verifier-fraction:{entry_id}"),
        )
        for line_no, (account, side) in enumerate(((debit_account, DEBIT), (credit_account, CREDIT)), 1):
            app.execute(
                "INSERT INTO journal_lines (entry_id, line_no, account_id, side, amount_minor) "
                "VALUES (%s, %s, %s, %s, %s::numeric)",
                (entry_id, line_no, account, side, AS_WRITTEN),
            )
            app.execute(
                "UPDATE accounts SET balance_minor = balance_minor + %s, version = version + 1 WHERE id = %s",
                (balance_change(sides[account], side, AS_ROUNDED), account),
            )
        app.commit()
    return entry_id


def blocked_on_the_schema(
    settings: StackSettings, catalog: Catalog, before: dict[str, int]
) -> dict[str, Any]:
    output = ledgerlake(settings, "run", exit_code=1)
    record = records(catalog, NAMES)[-1]
    assert (record["state"], failed_checks(record)) == ("blocked", ["C5"])
    assert json.loads(record["check_results"]).keys() == {"C5"}
    assert record["checkpoint_id"] is None
    assert main_snapshots(catalog, NAMES) == before
    report = report_of(output)
    [check] = report["failed_checks"]
    assert (check["check"], check["resolvable"], check["resolve_commands"]) == ("C5", False, [])
    assert report["read_up_to_lsn"] is None
    return record


def test_the_type_changes_send_no_line_and_a_fraction_is_taken_off_as_the_source_rounds_it(
    fault_stack: StackSettings,
) -> None:
    catalog = connect_catalog(fault_stack.lake)
    write_traffic(fault_stack)
    assert "published" in ledgerlake(fault_stack, "run")
    start = count_lines(fault_stack, catalog)
    published_record = records(catalog, NAMES)[-1]
    degraded_before = degraded_accounts(catalog)
    assert amount_type(fault_stack) == "bigint"

    # 1. The type is changed and put back, and nothing is written in between.
    before = main_snapshots(catalog, NAMES)
    try:
        faults.set_amount_type(fault_stack.source, faults.CHANGED_AMOUNT_TYPE)
        assert amount_type(fault_stack) == "numeric"
        blocked = blocked_on_the_schema(fault_stack, catalog, before)
        assert blocked["cursor_lsn"] == published_record["cursor_lsn"]
    finally:
        # Also if something went wrong: every later run on this stack would be blocked.
        ledgerlake(fault_stack, "dev", "fault", "restore-type")
    assert amount_type(fault_stack) == "bigint"
    assert "published" in ledgerlake(fault_stack, "run")
    quiet = count_lines(fault_stack, catalog)
    # Postgres has written every line twice more, and the topic has not grown by one message.
    print(f"\nbefore the type was changed and put back: {start}")
    print(f"after it:                                 {quiet}")
    assert quiet == start

    # 2. The fault, and an entry with a fraction while the type is changed. Its two merchants are
    # funded first: what is written while the type is changed goes to quarantine, platform accounts too.
    with connect(fault_stack.source, APP) as app:
        platform = load_platform_accounts(app)["EUR"]
        debit_account = faults.open_fault_merchant(app, platform, 10_000)
        credit_account = faults.open_fault_merchant(app, platform, 10_000)
    before = main_snapshots(catalog, NAMES)
    try:
        whole = uuid.UUID(ledgerlake(fault_stack, "dev", "fault", "change-type").split()[-1])
        fraction = post_an_entry_with_a_fraction(fault_stack, debit_account, credit_account)
        assert amounts_of(fault_stack, whole) == ["100.00", "100.00"]
        assert amounts_of(fault_stack, fraction) == [AS_WRITTEN, AS_WRITTEN]
        print(f"\nwhile the type is changed: {amounts_of(fault_stack, whole)} and {[AS_WRITTEN] * 2}")
        blocked_on_the_schema(fault_stack, catalog, before)
    finally:
        ledgerlake(fault_stack, "dev", "fault", "restore-type")
    assert amounts_of(fault_stack, whole) == ["100", "100"]
    assert amounts_of(fault_stack, fraction) == [str(AS_ROUNDED), str(AS_ROUNDED)]

    write_traffic(fault_stack)
    output = ledgerlake(fault_stack, "run")

    in_quarantine = {
        source_tx_of(fault_stack, whole): "100.00",
        source_tx_of(fault_stack, fraction): AS_WRITTEN,
    }
    told = [line for line in output.splitlines() if "quarantined source transaction" in line]
    print(f"once it is put back: {amounts_of(fault_stack, whole)}, {amounts_of(fault_stack, fraction)}")
    print(output)
    assert len(told) == 2, output
    for source_tx, amount in in_quarantine.items():
        [line] = [line for line in told if f"source transaction {source_tx} (C2): journal_lines" in line]
        assert f"amount_minor is '{amount}'" in line
    record = records(catalog, NAMES)[-1]
    assert (record["state"], failed_checks(record)) == ("complete", [])
    assert json.loads(record["check_results"])["S1"] == []  # it ran, and passed
    assert sorted(json.loads(record["quarantined_source_txs"])) == sorted(in_quarantine)
    # The four merchants of the two entries are degraded, and no platform account.
    touched = {*accounts_of(fault_stack, whole), *accounts_of(fault_stack, fraction)}
    assert len(touched) == 4
    assert {debit_account, credit_account} < touched
    assert not touched & degraded_before
    assert degraded_accounts(catalog) == degraded_before | touched
    # In quarantine the amounts are as change capture sent them, as text.
    rejected = catalog.load_table(NAMES.rejected_events).scan().to_arrow().to_pylist()
    mine = [row for row in rejected if row["run_id"] == record["run_id"]]
    assert {row["rejected_by"] for row in mine} == {"C2"}
    assert {
        source_tx: sorted(
            json.loads(row["after"])["amount_minor"]
            for row in mine
            if (row["source_tx_id"], row["source_table"]) == (source_tx, "journal_lines")
        )
        for source_tx in in_quarantine
    } == {source_tx: [amount, amount] for source_tx, amount in in_quarantine.items()}

    # The lines topic has one message for each line that Postgres has gained, and so has bronze. Four
    # of these lines are in quarantine.
    after = count_lines(fault_stack, catalog)
    print(f"after the fault and the run: {after}, S1 {json.loads(record['check_results'])['S1']}")
    gained = after.source - quiet.source
    assert gained > 4
    assert after.kafka - quiet.kafka == gained
    assert after.bronze - quiet.bronze == gained
    assert after.silver - quiet.silver == gained - 4
    assert_silver_is_the_source_without(
        fault_stack, catalog, quarantined_entries(fault_stack), degraded_accounts(catalog)
    )

    # A later run counts the two again, from quarantine, and still agrees with the source.
    write_traffic(fault_stack)
    ledgerlake(fault_stack, "run")
    later = records(catalog, NAMES)[-1]
    assert (later["state"], failed_checks(later)) == ("complete", [])
    assert json.loads(later["check_results"])["S1"] == []
    assert json.loads(later["quarantined_source_txs"]) == []
    assert later["degraded_accounts"] == record["degraded_accounts"]
