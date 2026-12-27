"""Step 1: set the stack up in the order SPEC.md gives for `dev up` (steps 2 to 6).

Roles and schema, then the publication and the replication slot, then the topics, then the
Lakekeeper warehouse, and only then the first rows. Every part is skipped if it already exists.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow.fs
from confluent_kafka.admin import AdminClient, NewTopic
from psycopg import sql

from common import (
    ALL_TOPICS,
    BUCKET,
    WAREHOUSE,
    env,
    heading,
    http_json,
    kafka_bootstrap,
    lakekeeper_url,
    s3_endpoint,
    source_conn,
)

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"
SLOT = "ledgerlake"


def create_roles() -> None:
    heading("roles")
    roles = {
        "ledger_owner": ("LOGIN CREATEDB", "SOURCE_DB_SUPERUSER_PASSWORD"),
        "ledger_app": ("LOGIN", "SOURCE_DB_APP_PASSWORD"),
        "ledger_run": ("LOGIN", "SOURCE_DB_RUN_PASSWORD"),
        "ledger_cdc": ("LOGIN REPLICATION", "SOURCE_DB_CDC_PASSWORD"),
    }
    with source_conn("postgres", autocommit=True) as conn:
        for role, (options, password_var) in roles.items():
            exists = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone()
            if exists:
                print(f"{role}: exists")
                continue
            conn.execute(
                sql.SQL("CREATE ROLE {} {} PASSWORD {}").format(
                    sql.Identifier(role), sql.SQL(options), sql.Literal(env(password_var))
                )
            )
            print(f"{role}: created ({options})")
        # The owner creates tables in schema public and the publication in this database.
        conn.execute("GRANT CREATE ON DATABASE ledger TO ledger_owner")
        conn.execute("GRANT CREATE, USAGE ON SCHEMA public TO ledger_owner")
        conn.execute("GRANT USAGE ON SCHEMA public TO ledger_app, ledger_run, ledger_cdc")


def apply_schema() -> None:
    heading("schema")
    with source_conn("ledger_owner") as conn:
        if conn.execute("SELECT to_regclass('public.accounts')").fetchone()[0]:  # type: ignore[index]
            print("schema: exists")
            return
        conn.execute((SQL_DIR / "schema.sql").read_text(encoding="utf-8"))  # type: ignore[arg-type]
        conn.commit()
        print("schema: applied as ledger_owner")


def create_slot() -> None:
    heading("replication slot")
    with source_conn("ledger_cdc", autocommit=True) as conn:
        row = conn.execute(
            "SELECT plugin, restart_lsn, confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = %s", (SLOT,)
        ).fetchone()
        if row:
            print(f"slot {SLOT}: exists {row}")
            return
        created = conn.execute("SELECT * FROM pg_create_logical_replication_slot(%s, 'pgoutput')", (SLOT,)).fetchone()
        print(f"slot {SLOT}: created as ledger_cdc at {created}")
        rows = conn.execute("SELECT count(*) FROM accounts").fetchone()
        print(f"rows in accounts when the slot was created: {rows[0]}")  # type: ignore[index]


def create_topics() -> None:
    heading("topics")
    admin = AdminClient({"bootstrap.servers": kafka_bootstrap()})
    existing = set(admin.list_topics(timeout=20).topics)
    # One partition each, and events are kept for ever: `dev down` is what removes them.
    new = [NewTopic(t, num_partitions=1, replication_factor=1, config={"retention.ms": "-1"}) for t in ALL_TOPICS if t not in existing]
    # The client rejects an empty list, so a second run must not call it at all.
    for topic, future in (admin.create_topics(new).items() if new else []):
        future.result(timeout=20)
        print(f"{topic}: created")
    for topic in sorted(set(ALL_TOPICS) & existing):
        print(f"{topic}: exists")


def create_warehouse() -> None:
    heading("object storage and warehouse")
    s3 = pyarrow.fs.S3FileSystem(
        endpoint_override=s3_endpoint(),
        access_key=env("SILO_ROOT_USER"),
        secret_key=env("SILO_ROOT_PASSWORD"),
        region="local-01",
        force_virtual_addressing=False,
        allow_bucket_creation=True,
    )
    s3.create_dir(BUCKET)
    print(f"bucket {BUCKET}: present at {s3_endpoint()}")

    status, body = http_json("POST", f"{lakekeeper_url()}/management/v1/bootstrap", {"accept-terms-of-use": True})
    print(f"lakekeeper bootstrap: HTTP {status} {'' if status < 300 else body}")

    status, body = http_json("GET", f"{lakekeeper_url()}/management/v1/warehouse")
    names = [w["name"] for w in body["warehouses"]] if status == 200 else []
    if WAREHOUSE in names:
        print(f"warehouse {WAREHOUSE}: exists")
        return
    status, body = http_json(
        "POST",
        f"{lakekeeper_url()}/management/v1/warehouse",
        {
            "warehouse-name": WAREHOUSE,
            "storage-profile": {
                "type": "s3",
                "bucket": BUCKET,
                "key-prefix": "warehouse",
                "endpoint": s3_endpoint(),
                "region": "local-01",
                "path-style-access": True,
                "flavor": "s3-compat",
                # Vended credentials: DuckDB cannot use remote signing.
                "sts-enabled": True,
            },
            "storage-credential": {
                "type": "s3",
                "credential-type": "access-key",
                "access-key-id": env("SILO_ROOT_USER"),
                "secret-access-key": env("SILO_ROOT_PASSWORD"),
            },
        },
    )
    if status < 300:
        profile = body["storage-profile"]
        print(f"warehouse {WAREHOUSE}: HTTP {status}, endpoint {profile['endpoint']}, sts-enabled {profile['sts-enabled']}")
    else:
        print(f"warehouse {WAREHOUSE}: HTTP {status} {body}")
    if status >= 300:
        raise SystemExit("could not create the warehouse")


def insert_platform_accounts() -> None:
    heading("platform accounts (the first rows)")
    with source_conn("ledger_owner") as conn:
        slot = conn.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name = %s", (SLOT,)).fetchone()
        if not slot:
            raise SystemExit("refusing to insert: the replication slot does not exist, the rows would never be captured")
        count = conn.execute("SELECT count(*) FROM accounts").fetchone()[0]  # type: ignore[index]
        if count:
            print(f"accounts: {count} rows exist")
            return
        conn.execute((SQL_DIR / "platform_accounts.sql").read_text(encoding="utf-8"))  # type: ignore[arg-type]
        conn.commit()
        count = conn.execute("SELECT count(*) FROM accounts").fetchone()[0]  # type: ignore[index]
        print(f"accounts: inserted {count} platform accounts, after the slot")


if __name__ == "__main__":
    create_roles()
    apply_schema()
    create_slot()
    create_topics()
    create_warehouse()
    insert_platform_accounts()
