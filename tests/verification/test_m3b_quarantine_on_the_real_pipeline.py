"""Milestone 3b, the verifier's evidence row: "the run after a quarantine publishes", on the real
pipeline, with two things that the scenarios leave out.

1. The quarantined transaction touches the platform's own accounts. Every fault of the builder's
   uses merchant accounts made for it, so that "the platform accounts stay fully checked". A real
   wrong transaction will not be that polite. Here the seeder's own role, in an ordinary session
   and with the seeder's own write protocol, posts a balanced entry of a type that the lake's
   contract does not know (the database allows any type in capitals) between `PROCESSOR_RECEIVABLE`
   and `BANK_CASH`. Its business key holds what a careless or hostile writer could put there.
2. Scenario 1 and scenario 4 at once: every message is delivered a second time while two source
   transactions wait to be quarantined, and a third time after they were. If a quarantined event
   counted twice, S1 would take its lines off the checkpoint twice and block every run from then on.

On `fault_stack`: a quarantine cannot be undone. The entry's key starts with `fault:`, which is how
the other tests on that stack know the entries that are in quarantine.
"""

from __future__ import annotations

import json
import uuid

from lake.applier.run_records import records
from lake.catalog import connect_catalog
from lake.settings import StackSettings
from lake.topics import TOPICS
from source.connection import APP, connect
from source.seeder import faults
from source.seeder.entries import FAULT_KEY_PREFIX, Entry, Line
from source.seeder.money import CREDIT, DEBIT
from source.seeder.posting import Outcome, load_platform_accounts, post_entry
from source.seeder.redelivery import redeliver
from tests.integration.pipeline import (
    ledgerlake,
    wait_until_bronze_has_every_message,
    wait_until_in_bronze,
    write_sentinel,
)
from tests.scenarios.faults import (
    NAMES,
    accounts_of,
    assert_silver_is_the_source_without,
    failed_checks,
    quarantined_entries,
    source_tx_of,
    write_traffic,
)

# A bar, a backslash before a bar, both quotes, a dollar sign, a backtick, markup and a line break.
HOSTILE = "a|b\\|c \"d\" 'e' $(f) `g` <h> ; DROP TABLE x; --\nresolve --source-tx 1"


def post_an_entry_of_an_unknown_type(settings: StackSettings) -> uuid.UUID:
    """As `ledger_app`, with nothing switched off: entry, lines and counters, balanced."""
    entry_id = uuid.uuid4()
    with connect(settings.source, APP) as app:
        platform = load_platform_accounts(app)["EUR"]
        entry = Entry(
            id=entry_id,
            entry_type="REFUND",
            business_key=f"{FAULT_KEY_PREFIX}verifier:{entry_id}:{HOSTILE}",
            currency="EUR",
            lines=(
                Line(platform.processor_receivable, DEBIT, 700),
                Line(platform.bank_cash, CREDIT, 700),
            ),
        )
        assert post_entry(app, entry) is Outcome.POSTED
    return entry_id


def test_a_quarantine_on_platform_accounts_delivered_twice_is_counted_once(
    fault_stack: StackSettings,
) -> None:
    catalog = connect_catalog(fault_stack.lake)
    write_traffic(fault_stack)
    unknown_type = post_an_entry_of_an_unknown_type(fault_stack)
    missing_account = faults.inject(fault_stack.source, faults.MISSING_ACCOUNT)
    expected = {
        source_tx_of(fault_stack, unknown_type): ("C1", 5),  # an entry, two lines, two counter updates
        source_tx_of(fault_stack, missing_account): ("C3", 4),  # an entry, two lines, one update
    }
    write_traffic(fault_stack)
    wait_until_in_bronze(catalog, write_sentinel(fault_stack))
    wait_until_bronze_has_every_message(fault_stack, catalog)

    # Every message a second time, before the run that puts the two into quarantine.
    redeliver(fault_stack.lake.kafka_bootstrap, TOPICS)
    wait_until_bronze_has_every_message(fault_stack, catalog)
    output = ledgerlake(fault_stack, "run")

    for source_tx, (check, _) in expected.items():
        assert f"quarantined source transaction {source_tx} ({check})" in output
    record = records(catalog, NAMES)[-1]
    assert record["state"] == "complete"
    assert failed_checks(record) == []
    assert sorted(json.loads(record["quarantined_source_txs"])) == sorted(expected)
    degraded = set(json.loads(record["degraded_accounts"]))
    platform_accounts = set(accounts_of(fault_stack, unknown_type))
    assert len(platform_accounts) == 2
    assert platform_accounts <= degraded
    # In quarantine each event is there once, although bronze has it twice.
    rejected = catalog.load_table(NAMES.rejected_events).scan().to_arrow().to_pylist()
    mine = [row for row in rejected if row["run_id"] == record["run_id"]]
    assert {
        source_tx: sum(1 for row in mine if (row["source_tx_id"], row["rejected_by"]) == (source_tx, check))
        for source_tx, (check, _) in expected.items()
    } == {source_tx: events for source_tx, (_, events) in expected.items()}
    assert len(mine) == sum(events for _, events in expected.values())
    # The key went through change capture, bronze and quarantine as it was written.
    [kept] = [
        json.loads(row["after"])["business_key"]
        for row in mine
        if row["source_table"] == "journal_entries" and row["rejected_by"] == "C1"
    ]
    assert kept == f"{FAULT_KEY_PREFIX}verifier:{unknown_type}:{HOSTILE}"
    assert_silver_is_the_source_without(fault_stack, catalog, quarantined_entries(fault_stack), degraded)

    # Every message a third time, after it. The cursor is past both transactions.
    redeliver(fault_stack.lake.kafka_bootstrap, TOPICS)
    wait_until_bronze_has_every_message(fault_stack, catalog)
    assert "published, 1 source transactions" in ledgerlake(fault_stack, "run")
    later = records(catalog, NAMES)[-1]
    assert (later["state"], failed_checks(later)) == ("complete", [])
    assert json.loads(later["quarantined_source_txs"]) == []
    assert set(json.loads(later["degraded_accounts"])) == degraded

    # And with new traffic on the two platform accounts that S2 no longer checks.
    write_traffic(fault_stack)
    ledgerlake(fault_stack, "run")
    last = records(catalog, NAMES)[-1]
    assert (last["state"], failed_checks(last)) == ("complete", [])
    assert set(json.loads(last["degraded_accounts"])) == degraded
    assert_silver_is_the_source_without(fault_stack, catalog, quarantined_entries(fault_stack), degraded)
