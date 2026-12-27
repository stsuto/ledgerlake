"""Step 5: kill Debezium while it is in the middle of one source transaction.

Answers the second half of spike question 4: do the event counts in the END marker stay right
after a hard kill and a restart?

One source transaction with many lines is committed. Postgres hands it to Debezium only at
commit, so "the middle" means: some of its events are in Kafka and its END marker is not.
This is an experiment, not a test: it watches the topic to pick the moment of the kill.
"""

from __future__ import annotations

import subprocess
import time
import uuid
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition

from common import TABLE_TOPICS, TRANSACTION_TOPIC, heading, kafka_bootstrap, read_topic, source_conn

LINES = 200_000
LINES_TOPIC = "ledger.public.journal_lines"
SPIKE_DIR = Path(__file__).resolve().parent.parent


def compose(*args: str) -> str:
    result = subprocess.run(["docker", "compose", "--profile", "capture", *args], cwd=SPIKE_DIR, capture_output=True, text=True, check=True)
    return result.stdout.strip()


def high_watermark(consumer: Consumer, topic: str) -> int:
    return consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)[1]


def end_marker(txid: int) -> dict | None:
    for _, _, value in read_topic(TRANSACTION_TOPIC):
        if value["status"] == "END" and value["id"].split(":")[0] == str(txid):
            return value
    return None


def main() -> None:
    consumer = Consumer({"bootstrap.servers": kafka_bootstrap(), "group.id": "spike-unused", "enable.auto.commit": False})
    baseline = {topic: high_watermark(consumer, topic) for topic in [*TABLE_TOPICS, TRANSACTION_TOPIC]}

    heading(f"one source transaction: an entry with {LINES:,} lines and two account updates")
    entry_id = uuid.uuid4()
    with source_conn("postgres") as conn:
        # Triggers off, only so that the commit does not run the balance trigger 200,000 times.
        conn.execute("SET session_replication_role = replica")
        cash, receivable = (
            conn.execute("SELECT id FROM accounts WHERE code = %s AND currency = 'EUR' AND merchant_id IS NULL", (code,)).fetchone()[0]  # type: ignore[index]
            for code in ("BANK_CASH", "PROCESSOR_RECEIVABLE")
        )
        conn.execute(
            "INSERT INTO journal_entries (id, entry_type, business_key, currency, created_at) VALUES (%s, 'SETTLEMENT', %s, 'EUR', %s)",
            (entry_id, f"spike:big:{entry_id}", datetime.now(UTC)),
        )
        conn.execute(
            "INSERT INTO journal_lines (entry_id, line_no, account_id, side, amount_minor) "
            "SELECT %s, g, CASE WHEN g %% 2 = 1 THEN %s ELSE %s END, CASE WHEN g %% 2 = 1 THEN 'DEBIT' ELSE 'CREDIT' END, 1 "
            "FROM generate_series(1, %s) AS g",
            (entry_id, cash, receivable, LINES),
        )
        conn.execute("UPDATE accounts SET version = version + 1 WHERE id IN (%s, %s)", (cash, receivable))
        txid = int(conn.execute("SELECT pg_current_xact_id()::text::bigint").fetchone()[0])  # type: ignore[index]
        conn.commit()
    expected = LINES + 3
    print(f"committed txid {txid}: {expected:,} events expected (1 entry, {LINES:,} lines, 2 account updates)")

    heading("kill")
    threshold = baseline[LINES_TOPIC] + LINES // 4
    deadline = time.monotonic() + 120
    while high_watermark(consumer, LINES_TOPIC) < threshold:
        if time.monotonic() > deadline:
            raise SystemExit("Debezium did not deliver a quarter of the lines within 120 s")
        time.sleep(0.05)
    container = compose("ps", "-q", "debezium")
    subprocess.run(["docker", "kill", container], capture_output=True, check=True)
    delivered = high_watermark(consumer, LINES_TOPIC) - baseline[LINES_TOPIC]
    print(f"docker kill sent when {delivered:,} of {LINES:,} line events were in Kafka")
    print(f"END marker of txid {txid} in Kafka at the kill: {end_marker(txid) is not None}")
    if end_marker(txid) is not None or delivered >= LINES:
        raise SystemExit("too late: the transaction was already complete. Raise LINES and run again.")

    heading("restart")
    compose("up", "-d", "debezium")
    deadline = time.monotonic() + 300
    while (end := end_marker(txid)) is None:
        if time.monotonic() > deadline:
            raise SystemExit("no END marker within 300 s of the restart")
        time.sleep(2)
    print(f"END marker arrived: id={end['id']} event_count={end['event_count']:,}")
    print(f"declared per table: { {c['data_collection']: c['event_count'] for c in end['data_collections']} }")

    heading("what is in Kafka for this transaction")
    total, distinct, orders = Counter(), {}, []
    for topic in TABLE_TOPICS:
        seen: set[tuple[object, int]] = set()
        for _, key, value in read_topic(topic, baseline[topic]):
            if value["source"]["txId"] != txid:
                continue
            total[topic] += 1
            seen.add((str(key), value["source"]["lsn"]))
            orders.append(value["transaction"]["total_order"])
        distinct[topic] = len(seen)
    for topic in TABLE_TOPICS:
        if total[topic]:
            print(f"  {topic}: {total[topic]:,} messages, {distinct[topic]:,} distinct (primary key, LSN), {total[topic] - distinct[topic]:,} repeated")
    all_distinct = sum(distinct.values())
    print(f"distinct events: {all_distinct:,}   END event_count: {end['event_count']:,}   expected: {expected:,}")
    print(f"distinct == event_count == expected: {all_distinct == end['event_count'] == expected}")
    if not all_distinct == end["event_count"] == expected:
        raise SystemExit("FAILED: the counts do not agree")
    print(f"total_order runs from {min(orders)} to {max(orders):,}; distinct values {len(set(orders)):,}")
    markers = [v for _, _, v in read_topic(TRANSACTION_TOPIC, baseline[TRANSACTION_TOPIC]) if v["id"].split(":")[0] == str(txid)]
    print(f"markers for this transaction: {dict(Counter(m['status'] for m in markers))}")

    heading("the stream continues: one ordinary transaction after the restart")
    with source_conn("ledger_app") as conn:
        conn.execute("SELECT id FROM accounts WHERE id = ANY(%s) ORDER BY id FOR UPDATE", ([cash, receivable],))
        small = uuid.uuid4()
        conn.execute(
            "INSERT INTO journal_entries (id, entry_type, business_key, currency, created_at) VALUES (%s, 'SETTLEMENT', %s, 'EUR', %s)",
            (small, f"spike:after-kill:{small}", datetime.now(UTC)),
        )
        conn.execute(
            "INSERT INTO journal_lines (entry_id, line_no, account_id, side, amount_minor) VALUES (%s, 1, %s, 'DEBIT', 5), (%s, 2, %s, 'CREDIT', 5)",
            (small, cash, small, receivable),
        )
        conn.execute("UPDATE accounts SET balance_minor = balance_minor + 5, version = version + 1 WHERE id = %s", (cash,))
        conn.execute("UPDATE accounts SET balance_minor = balance_minor - 5, version = version + 1 WHERE id = %s", (receivable,))
        after_txid = int(conn.execute("SELECT pg_current_xact_id()::text::bigint").fetchone()[0])  # type: ignore[index]
        conn.commit()
    deadline = time.monotonic() + 60
    while (after_end := end_marker(after_txid)) is None:
        if time.monotonic() > deadline:
            raise SystemExit("no END marker for the follow-up transaction within 60 s")
        time.sleep(1)
    print(f"txid {after_txid}: END event_count={after_end['event_count']} (5 expected: 1 entry, 2 lines, 2 account updates)")
    if after_end["event_count"] != 5:
        raise SystemExit("FAILED: the follow-up transaction has the wrong count")
    consumer.close()


if __name__ == "__main__":
    main()
