"""Shared helpers for the spike steps. Settings come from spike/.env via `uv run --env-file .env`."""

from __future__ import annotations

import json
import os
import sys
import urllib.error
import urllib.request
from typing import Any

import psycopg
from confluent_kafka import Consumer, TopicPartition
from pyiceberg.catalog import Catalog, load_catalog

# On Windows a redirected stdout defaults to the ANSI code page, which cannot encode the
# box characters DuckDB prints. Every step imports this module, so set UTF-8 once here.
sys.stdout.reconfigure(encoding="utf-8")  # type: ignore[union-attr]

TOPIC_PREFIX = "ledger"
TABLE_TOPICS = [
    f"{TOPIC_PREFIX}.public.accounts",
    f"{TOPIC_PREFIX}.public.journal_entries",
    f"{TOPIC_PREFIX}.public.journal_lines",
    f"{TOPIC_PREFIX}.public.source_checkpoints",
]
TRANSACTION_TOPIC = f"{TOPIC_PREFIX}.transaction"
ALL_TOPICS = [*TABLE_TOPICS, TRANSACTION_TOPIC]

# The stack publishes its ports on IPv4 loopback only. "localhost" resolves to ::1 first on
# Windows, which makes every client stall or fail, so the address is spelled out.
HOST = "127.0.0.1"

WAREHOUSE = "ledgerlake"
BUCKET = "ledgerlake"


def env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise SystemExit(f"{name} is not set. Run with: uv run --env-file .env python steps/<step>.py")
    return value


def source_conn(role: str = "postgres", autocommit: bool = False) -> psycopg.Connection[tuple[Any, ...]]:
    passwords = {
        "postgres": "SOURCE_DB_SUPERUSER_PASSWORD",
        "ledger_owner": "SOURCE_DB_SUPERUSER_PASSWORD",  # spike only: the owner shares it
        "ledger_app": "SOURCE_DB_APP_PASSWORD",
        "ledger_run": "SOURCE_DB_RUN_PASSWORD",
        "ledger_cdc": "SOURCE_DB_CDC_PASSWORD",
    }
    return psycopg.connect(
        host=HOST,
        port=int(env("SOURCE_DB_PORT")),
        dbname="ledger",
        user=role,
        password=env(passwords[role]),
        autocommit=autocommit,
    )


def kafka_bootstrap() -> str:
    return f"{HOST}:{env('KAFKA_PORT')}"


def s3_endpoint() -> str:
    # One name for both worlds: the compose network alias of the Silo container, and
    # 127.0.0.1 on the host, because *.localhost resolves to loopback there.
    return f"http://silo.localhost:{env('SILO_PORT')}"


def lakekeeper_url() -> str:
    return f"http://{HOST}:{env('LAKEKEEPER_PORT')}"


def catalog() -> Catalog:
    return load_catalog("lakekeeper", type="rest", uri=f"{lakekeeper_url()}/catalog", warehouse=WAREHOUSE)


def http_json(method: str, url: str, body: dict[str, Any] | None = None) -> tuple[int, Any]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else None
    except urllib.error.HTTPError as error:
        raw = error.read()
        try:
            return error.code, json.loads(raw)
        except ValueError:
            return error.code, raw.decode(errors="replace")


def read_topic(topic: str, start: int = 0) -> list[tuple[int, Any, Any]]:
    """Every message of a one-partition topic from `start` to the current end: (offset, key, value).

    No consumer group: the partition is assigned by hand, as the bronze writer will do it.
    """
    consumer = Consumer(
        {
            "bootstrap.servers": kafka_bootstrap(),
            "group.id": "spike-unused",  # required by the client, never used: nothing is committed
            "enable.auto.commit": False,
            "auto.offset.reset": "error",
        }
    )
    partition = TopicPartition(topic, 0)
    low, high = consumer.get_watermark_offsets(partition, timeout=10)
    messages: list[tuple[int, Any, Any]] = []
    if high > max(start, low):
        consumer.assign([TopicPartition(topic, 0, max(start, low))])
        while True:
            message = consumer.poll(5.0)
            if message is None:
                raise SystemExit(f"{topic}: no message within 5s before offset {high}")
            if message.error():
                raise SystemExit(f"{topic}: {message.error()}")
            key = json.loads(message.key()) if message.key() else None
            value = json.loads(message.value()) if message.value() else None
            messages.append((message.offset(), key, value))
            if message.offset() >= high - 1:
                break
    consumer.close()
    return messages


def heading(text: str) -> None:
    print(f"\n=== {text}")
