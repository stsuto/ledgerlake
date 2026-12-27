"""Step 3: land the captured events in an Iceberg table and read them back with DuckDB.

Answers spike questions 2 (snapshot properties survive through Lakekeeper) and 9 (how the
DuckDB Iceberg extension is pinned), and the milestone criterion "a row inserted in Postgres
is readable from an Iceberg table in DuckDB".
"""

from __future__ import annotations

import hashlib
import json
import uuid
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow as pa
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError

from common import ALL_TOPICS, TRANSACTION_TOPIC, WAREHOUSE, catalog, heading, lakekeeper_url, read_topic

TABLE = "bronze.cdc_events"
OFFSETS_PROPERTY = "ledgerlake.offsets"

ENVELOPE = pa.schema(
    [
        pa.field("source_table", pa.string(), nullable=False),
        pa.field("op", pa.string(), nullable=False),
        pa.field("lsn", pa.int64()),
        pa.field("source_tx_id", pa.int64()),
        pa.field("source_ts", pa.timestamp("us", tz="UTC")),
        pa.field("topic", pa.string(), nullable=False),
        pa.field("partition", pa.int32(), nullable=False),
        pa.field("offset", pa.int64(), nullable=False),
        pa.field("key", pa.string()),
        pa.field("before", pa.string()),
        pa.field("after", pa.string()),
        pa.field("batch_id", pa.string(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


def to_row(topic: str, offset: int, key: object, value: dict, batch_id: str, now: datetime) -> dict:
    """One Kafka message as one bronze row. Row images stay JSON strings."""
    if topic == TRANSACTION_TOPIC:
        # A marker's id is "<txid>:<lsn>". Only the txid groups a transaction; the lsn of an
        # END marker is the position just past the commit record.
        txid, lsn = value["id"].split(":")
        return {
            "source_table": "_transaction", "op": value["status"], "lsn": int(lsn), "source_tx_id": int(txid),
            "source_ts": datetime.fromtimestamp(value["ts_ms"] / 1000, UTC), "topic": topic, "partition": 0, "offset": offset,
            "key": json.dumps(key), "before": None, "after": json.dumps(value), "batch_id": batch_id, "ingested_at": now,
        }
    source = value["source"]
    return {
        "source_table": source["table"], "op": value["op"], "lsn": source["lsn"], "source_tx_id": source["txId"],
        "source_ts": datetime.fromtimestamp(source["ts_ms"] / 1000, UTC), "topic": topic, "partition": 0, "offset": offset,
        "key": json.dumps(key), "before": json.dumps(value["before"]) if value.get("before") else None,
        "after": json.dumps(value["after"]) if value.get("after") else None, "batch_id": batch_id, "ingested_at": now,
    }


def write_batch() -> None:
    """One micro-batch: read every topic from the stored offset, append rows and offsets in one commit."""
    cat = catalog()
    try:
        cat.create_namespace("bronze")
    except NamespaceAlreadyExistsError:
        pass
    try:
        table = cat.load_table(TABLE)
    except NoSuchTableError:
        # No retries: a writer whose table state is stale must fail, not append again (SPEC.md, F9).
        table = cat.create_table(TABLE, schema=ENVELOPE, properties={"commit.retry.num-retries": "0"})
        print(f"created {TABLE} at {table.location()}")

    snapshot = table.current_snapshot()
    stored = json.loads(snapshot.summary.additional_properties[OFFSETS_PROPERTY]) if snapshot else {}
    print(f"offsets stored in the latest snapshot: {stored or 'none (the table is empty)'}")

    batch_id, now = uuid.uuid4().hex, datetime.now(UTC)
    rows: list[dict] = []
    next_offsets = dict(stored)
    for topic in ALL_TOPICS:
        start = stored.get(f"{topic}/0", 0)
        messages = read_topic(topic, start)
        rows += [to_row(topic, offset, key, value, batch_id, now) for offset, key, value in messages]
        # The next offset of EVERY partition goes into every commit, carried forward when unchanged.
        next_offsets[f"{topic}/0"] = (messages[-1][0] + 1) if messages else start
    if not rows:
        print("no new events: nothing appended")
        return
    table.append(pa.Table.from_pylist(rows, schema=ENVELOPE), snapshot_properties={OFFSETS_PROPERTY: json.dumps(next_offsets)})
    print(f"appended {len(rows)} rows as batch {batch_id}")


def main() -> None:
    heading("first batch")
    write_batch()

    heading("the snapshot summary, read back through a new catalog connection")
    table = catalog().load_table(TABLE)
    snapshot = table.current_snapshot()
    assert snapshot is not None
    print(f"snapshot {snapshot.snapshot_id}, operation {snapshot.summary.operation.value}")
    print(f"{OFFSETS_PROPERTY} = {snapshot.summary.additional_properties.get(OFFSETS_PROPERTY)}")
    print(f"table property commit.retry.num-retries = {table.properties.get('commit.retry.num-retries')}")

    heading("the same summary straight from the Lakekeeper REST API (no PyIceberg)")
    import urllib.request

    config = json.load(urllib.request.urlopen(f"{lakekeeper_url()}/catalog/v1/config?warehouse={WAREHOUSE}"))
    prefix = {**config.get("defaults", {}), **config.get("overrides", {})}["prefix"]
    raw = json.load(urllib.request.urlopen(f"{lakekeeper_url()}/catalog/v1/{prefix}/namespaces/bronze/tables/cdc_events"))
    current = raw["metadata"]["current-snapshot-id"]
    summary = next(s["summary"] for s in raw["metadata"]["snapshots"] if s["snapshot-id"] == current)
    print(f"{OFFSETS_PROPERTY} = {summary.get(OFFSETS_PROPERTY)}")

    heading("second batch, starting from the stored offsets")
    write_batch()
    arrow = catalog().load_table(TABLE).scan().to_arrow()
    positions = {(t, p, o) for t, p, o in zip(arrow["topic"].to_pylist(), arrow["partition"].to_pylist(), arrow["offset"].to_pylist())}
    print(f"rows in bronze: {arrow.num_rows}, distinct (topic, partition, offset): {len(positions)}")
    if arrow.num_rows != len(positions):
        raise SystemExit("FAILED: bronze holds a (topic, partition, offset) twice")

    heading("DuckDB reads the table through the catalog")
    con = duckdb.connect()
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")
    con.execute(f"ATTACH '{WAREHOUSE}' AS lake (TYPE iceberg, URI '{lakekeeper_url()}/catalog', AUTHORIZATION_TYPE 'none')")
    print(con.sql("SELECT source_table, op, count(*) AS events FROM lake.bronze.cdc_events GROUP BY ALL ORDER BY ALL"))
    print("the first row ever written to Postgres, as DuckDB reads it from Iceberg:")
    print(con.sql(
        "SELECT source_table, op, lsn, source_tx_id, after::JSON->>'code' AS code, after::JSON->>'currency' AS currency "
        "FROM lake.bronze.cdc_events WHERE source_table = 'accounts' ORDER BY lsn LIMIT 1"
    ))

    heading("DuckDB and its extensions")
    print(con.sql("SELECT version() AS duckdb, (SELECT source_id FROM pragma_version()) AS source_id"))
    print(con.sql(
        "SELECT extension_name, extension_version, installed_from, install_mode FROM duckdb_extensions() "
        "WHERE installed AND extension_name IN ('iceberg', 'httpfs', 'avro', 'aws', 'parquet', 'json') ORDER BY 1"
    ))
    heading("can the extension be pinned?")
    files = con.execute(
        "SELECT extension_name, extension_version, install_path FROM duckdb_extensions() "
        "WHERE installed AND extension_name IN ('httpfs', 'avro', 'iceberg') ORDER BY CASE extension_name WHEN 'httpfs' THEN 1 WHEN 'avro' THEN 2 ELSE 3 END"
    ).fetchall()
    # A new connection that may neither download nor auto-load anything: only the files on disk count.
    pinned = duckdb.connect(config={"autoinstall_known_extensions": False, "autoload_known_extensions": False})
    for name, version, path in files:
        digest = hashlib.sha256(Path(path).read_bytes()).hexdigest()
        pinned.execute(f"LOAD '{path}'")
        print(f"{name} {version}: sha256 {digest[:16]}..., {Path(path).stat().st_size:,} bytes, loaded by path")
    pinned.execute(f"ATTACH '{WAREHOUSE}' AS lake (TYPE iceberg, URI '{lakekeeper_url()}/catalog', AUTHORIZATION_TYPE 'none')")
    count = pinned.execute("SELECT count(*) FROM lake.bronze.cdc_events").fetchone()[0]  # type: ignore[index]
    print(f"with automatic install and load switched off, the files loaded by path read {count} rows from bronze")


if __name__ == "__main__":
    main()
