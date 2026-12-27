"""Step 2: write to the source in four ways and look at what Debezium put into Kafka.

Answers spike questions 3 (transaction topic through the Kafka sink), 4 first half (event
counts) and 8 (slot before the first write; rows written under session_replication_role =
replica; whether CHECK and UNIQUE still hold there). Also checks which role can take the
checkpoint's locks.

Run after `docker compose --profile capture up -d debezium`.
"""

from __future__ import annotations

import time
import uuid
from collections import Counter
from datetime import UTC, datetime

import psycopg

from common import TABLE_TOPICS, TRANSACTION_TOPIC, heading, read_topic, source_conn


def account_id(conn: psycopg.Connection, code: str, currency: str = "EUR") -> int:
    row = conn.execute("SELECT id FROM accounts WHERE code = %s AND currency = %s AND merchant_id IS NULL", (code, currency)).fetchone()
    assert row is not None
    return int(row[0])


def write_entry(conn: psycopg.Connection, business_key: str, lines: list[tuple[int, str, int]], update_counters: bool = True) -> int:
    """One entry in the caller's transaction, in the order SPEC.md fixes: entry, lines, counters.

    `lines` is (account_id, side, amount_minor). Returns the Postgres transaction id.
    """
    entry_id = uuid.uuid4()
    account_ids = sorted({a for a, _, _ in lines if a > 0})
    conn.execute("SELECT id FROM accounts WHERE id = ANY(%s) ORDER BY id FOR UPDATE", (account_ids,))
    conn.execute(
        "INSERT INTO journal_entries (id, entry_type, business_key, currency, created_at) VALUES (%s, 'SETTLEMENT', %s, 'EUR', %s)",
        (entry_id, business_key, datetime.now(UTC)),
    )
    for line_no, (account, side, amount) in enumerate(lines, start=1):
        conn.execute(
            "INSERT INTO journal_lines (entry_id, line_no, account_id, side, amount_minor) VALUES (%s, %s, %s, %s, %s)",
            (entry_id, line_no, account, side, amount),
        )
    if update_counters:
        for account, side, amount in lines:
            if account > 0:
                conn.execute(
                    "UPDATE accounts SET balance_minor = balance_minor + CASE WHEN normal_side = %s THEN %s ELSE -%s END, "
                    "version = version + 1 WHERE id = %s",
                    (side, amount, amount, account),
                )
    return int(conn.execute("SELECT pg_current_xact_id()::text::bigint").fetchone()[0])  # type: ignore[index]


def main() -> None:
    run = uuid.uuid4().hex[:8]
    txids: dict[str, int] = {}
    failures: list[str] = []

    heading("A. a balanced entry, written as ledger_app")
    with source_conn("ledger_app") as conn:
        cash, receivable = account_id(conn, "BANK_CASH"), account_id(conn, "PROCESSOR_RECEIVABLE")
        txids["balanced"] = write_entry(conn, f"spike:{run}:balanced", [(cash, "DEBIT", 1000), (receivable, "CREDIT", 1000)])
        conn.commit()
    print(f"committed, txid {txids['balanced']}")

    heading("B. a superuser session with session_replication_role = replica")
    with source_conn("postgres") as conn:
        conn.execute("SET session_replication_role = replica")
        try:
            conn.execute(
                "INSERT INTO journal_entries (id, entry_type, business_key, currency, created_at) VALUES (%s, 'X', %s, 'EUR', now())",
                (uuid.uuid4(), f"spike:{run}:balanced"),
            )
            print("UNIQUE (business_key): NOT enforced under replica")
            failures.append("UNIQUE not enforced under replica")
        except psycopg.errors.UniqueViolation as error:
            print(f"UNIQUE (business_key) still enforced: {error.diag.message_primary}")
        conn.rollback()

        conn.execute("SET session_replication_role = replica")
        try:
            conn.execute(
                "INSERT INTO journal_entries (id, entry_type, business_key, currency, created_at) VALUES (%s, 'X', %s, 'XXX', now())",
                (uuid.uuid4(), f"spike:{run}:xxx"),
            )
            print("CHECK (currency): NOT enforced under replica")
            failures.append("CHECK not enforced under replica")
        except psycopg.errors.CheckViolation as error:
            print(f"CHECK (currency) still enforced: {error.diag.message_primary}")
        conn.rollback()

        conn.execute("SET session_replication_role = replica")
        txids["unbalanced"] = write_entry(conn, f"spike:{run}:unbalanced", [(cash, "DEBIT", 100), (receivable, "CREDIT", 90)])
        conn.commit()
        print(f"unbalanced entry (debit 100, credit 90) committed, txid {txids['unbalanced']}: the balance trigger did not fire")

        conn.execute("SET session_replication_role = replica")
        txids["missing_account"] = write_entry(conn, f"spike:{run}:missing-account", [(cash, "DEBIT", 50), (-1, "CREDIT", 50)])
        conn.commit()
        print(f"line on account id -1 committed, txid {txids['missing_account']}: the foreign key did not fire")

    heading("C. the same unbalanced entry in an ordinary session")
    with source_conn("ledger_app") as conn:
        try:
            write_entry(conn, f"spike:{run}:unbalanced-ordinary", [(cash, "DEBIT", 100), (receivable, "CREDIT", 90)])
            conn.commit()
            print("committed: the database did NOT reject it")
            failures.append("an unbalanced entry committed in an ordinary session")
        except psycopg.errors.CheckViolation as error:
            print(f"rejected at commit: {error.diag.message_primary}")

    heading("D. who can take the checkpoint's locks")
    for role in ("ledger_run", "ledger_app"):
        with source_conn(role) as conn:
            try:
                conn.execute("LOCK TABLE journal_entries, journal_lines, accounts IN SHARE MODE")
                print(f"{role}: LOCK TABLE ... IN SHARE MODE succeeded")
                if role != "ledger_run":
                    failures.append(f"{role} could take the checkpoint's locks")
            except psycopg.errors.InsufficientPrivilege as error:
                print(f"{role}: {error.diag.message_primary}")
                if role == "ledger_run":
                    failures.append("ledger_run could not take the checkpoint's locks")
            conn.rollback()

    heading("E. what reached Kafka")
    last = txids["missing_account"]
    markers: list[dict] = []
    for _ in range(60):  # wait for the END marker of the last transaction, at most 60 s
        markers = [value for _, _, value in read_topic(TRANSACTION_TOPIC)]
        if any(m["status"] == "END" and m["id"].split(":")[0] == str(last) for m in markers):
            break
        time.sleep(1)
    else:
        raise SystemExit("the END marker of the last transaction did not arrive within 60 s")

    events: list[tuple[str, dict]] = []
    for topic in TABLE_TOPICS:
        messages = read_topic(topic)
        print(f"{topic}: {len(messages)} messages")
        events += [(topic, value) for _, _, value in messages]
    print(f"{TRANSACTION_TOPIC}: {len(markers)} messages")

    first = next(value for topic, value in events if topic.endswith(".accounts"))
    print(f"\nfirst accounts event: op={first['op']} snapshot={first['source']['snapshot']} code={first['after']['code']} "
          f"currency={first['after']['currency']} txId={first['source']['txId']} lsn={first['source']['lsn']}")
    print(f"ops seen on accounts: {dict(Counter(v['op'] for t, v in events if t.endswith('.accounts')))}")

    sample = next(v for t, v in events if t.endswith(".journal_lines") and v["source"]["txId"] == txids["balanced"])
    print(f"\na journal_lines event of the balanced entry:\n  source.txId={sample['source']['txId']} source.lsn={sample['source']['lsn']}"
          f"\n  transaction={sample['transaction']}\n  after={sample['after']}")
    update = next(v for t, v in events if t.endswith(".accounts") and v["source"]["txId"] == txids["balanced"])
    print(f"an accounts update of the same entry:\n  before.balance_minor={update['before']['balance_minor']} after.balance_minor={update['after']['balance_minor']}"
          f" (before has {len(update['before'])} columns)")

    print("\nmarkers and counts, per transaction written above:")
    for name, txid in txids.items():
        begin = next(m for m in markers if m["status"] == "BEGIN" and m["id"].split(":")[0] == str(txid))
        end = next(m for m in markers if m["status"] == "END" and m["id"].split(":")[0] == str(txid))
        seen = Counter(t.removeprefix("ledger.") for t, v in events if v["source"]["txId"] == txid)
        declared = {c["data_collection"]: c["event_count"] for c in end["data_collections"]}
        print(f"  {name}: BEGIN id={begin['id']}  END id={end['id']}  event_count={end['event_count']}")
        print(f"    declared per table: {declared}")
        print(f"    seen in topics:     {dict(seen)}  -> {'MATCH' if dict(seen) == declared else 'MISMATCH'}")
        if dict(seen) != declared:
            failures.append(f"event counts of {name} do not match its END marker")

    end_lsns = [int(m["id"].split(":")[1]) for m in markers if m["status"] == "END"]
    print(f"\nEND marker LSNs in topic order: rising = {end_lsns == sorted(end_lsns)} ({len(end_lsns)} markers)")
    print(f"a full END marker: {markers[-1]}")
    if end_lsns != sorted(end_lsns):
        failures.append("END marker LSNs do not rise in topic order")
    if first["op"] != "c" or sum(1 for t, v in events if t.endswith(".accounts") and v["op"] == "c") != 12:
        failures.append("the twelve platform accounts did not all arrive as creates")
    if failures:
        raise SystemExit("FAILED: " + "; ".join(failures))


if __name__ == "__main__":
    main()
