"""`dev up`, `dev seed`, `dev fault` and `dev down`: the compose stack, set up in the order of SPEC.md.

The order is the point. The replication slot exists before the first row is written, and
Debezium starts only after the slot was seen to exist. Both rules prevent the same failure:
rows that are in Postgres and never reach the lake, without any error.
"""

from __future__ import annotations

import hashlib
import os
import random
import subprocess
import time
from collections.abc import Callable
from pathlib import Path

from lake import setup as lake_setup
from lake.settings import REPO_ROOT, StackSettings
from lake.topics import TOPICS, create_topics
from source.schema import setup as source_setup
from source.seeder import faults
from source.seeder.redelivery import redeliver
from source.seeder.traffic import plan_traffic, run_traffic

DEBEZIUM_CONFIG = REPO_ROOT / "infra" / "debezium" / "application.properties"
DEBEZIUM_TIMEOUT_SECONDS = 180
REDELIVERY = "redelivery"  # the fault that is injected into Kafka and not into Postgres
# Besides the two packages: what infra/bronze-writer/Dockerfile copies, and the file itself.
WRITER_IMAGE_FILES = ("pyproject.toml", "uv.lock", ".python-version", "infra/bronze-writer/Dockerfile")


def up(settings: StackSettings) -> None:
    """Steps 1 to 7 of SPEC.md, "Architecture". Each skips what already exists."""
    source = settings.source
    steps: list[tuple[str, Callable[[], object]]] = [
        ("1. start Postgres, Kafka, Silo and Lakekeeper", lambda: compose(settings, "up", "-d", "--wait")),
        ("2. create the roles, apply the source schema", lambda: _apply_source_schema(settings)),
        ("3. create the publication and the replication slot", lambda: _create_change_stream(settings)),
        ("4. create the topics", lambda: create_topics(settings.lake.kafka_bootstrap)),
        ("5. ledgerlake init", lambda: lake_setup.init(settings)),
        ("6. insert the platform accounts", lambda: insert_first_rows(settings)),
        ("7. start Debezium and the bronze writer", lambda: start_capture(settings, DEBEZIUM_CONFIG)),
    ]
    started = time.monotonic()
    for title, step in steps:
        print(f"dev up: {title}", flush=True)
        step()
    slot_state = "reading" if source_setup.slot_is_active(source) else "NOT READING"
    print(f"dev up: done in {time.monotonic() - started:.0f} s; Debezium is {slot_state} the change stream")


def down(settings: StackSettings) -> None:
    """Remove the containers and every volume together. If Kafka's volume were reset and
    bronze's were not, the offsets stored in bronze would point at different events."""
    compose(settings, "--profile", "capture", "down", "--volumes", "--remove-orphans")


def seed(
    settings: StackSettings, *, seed: int | None, connections: int, operations: int, merchants: int
) -> None:
    """Write one plan of traffic. The seed is printed, so that the plan can be repeated."""
    chosen = random.randrange(2**32) if seed is None else seed
    plan = plan_traffic(
        chosen, connections=connections, operations_per_connection=operations, merchants=merchants
    )
    report = run_traffic(settings.source, plan)
    print(f"dev seed: seed {chosen}, {report.posted} entries posted on {connections} connections")
    for (kind, outcome), count in sorted(
        report.outcomes.items(), key=lambda item: (item[0][0], item[0][1].value)
    ):
        print(f"  {kind:<10} {outcome.value:<18} {count}")


def fault(settings: StackSettings, kind: str) -> None:
    """Break something on purpose, upstream of bronze (SPEC.md, "Seeder")."""
    if kind == REDELIVERY:
        sent = redeliver(settings.lake.kafka_bootstrap, TOPICS)
        print(f"dev fault: {sum(sent.values())} messages sent to Kafka a second time")
        return
    if kind == faults.RESTORE_TYPE:
        faults.set_amount_type(settings.source, faults.AMOUNT_TYPE)
        print(f"dev fault: journal_lines.amount_minor is {faults.AMOUNT_TYPE} again")
        return
    entry_id = faults.inject(settings.source, kind)
    print(f"dev fault: {kind}, journal entry {entry_id}")


def insert_first_rows(settings: StackSettings) -> None:
    source_setup.require_slot(settings.source)
    source_setup.insert_platform_accounts(settings.source)


def start_capture(settings: StackSettings, debezium_config: Path) -> None:
    """Start Debezium and the bronze writer, but only if Debezium's own slot exists.

    The name comes from Debezium's configuration and not from our constant: with a wrong name
    there, Debezium would create a second slot at the current position and skip every earlier
    row without an error (ADR-0001, "What the verifier added").
    """
    source_setup.require_slot(settings.source, configured_slot(debezium_config))
    _build_writer_image(settings)
    compose(settings, "up", "-d", "debezium", "bronze-writer")
    _wait_until_debezium_reads(settings)


def configured_slot(debezium_config: Path) -> str:
    prefix = "debezium.source.slot.name="
    names = [
        line.removeprefix(prefix).strip()
        for line in debezium_config.read_text(encoding="utf-8").splitlines()
        if line.startswith(prefix)
    ]
    if len(names) != 1 or not names[0]:
        # Without the setting Debezium uses the name "debezium" and creates that slot.
        raise source_setup.SlotMissing(f"{debezium_config} must set {prefix}<name> exactly once")
    return names[0]


def compose(settings: StackSettings, *args: str) -> str:
    """Run `docker compose`, with the settings as environment variables. Raises on failure."""
    result = subprocess.run(
        ["docker", "compose", *args],
        cwd=REPO_ROOT,
        env={**os.environ, **settings.env, "BRONZE_WRITER_TAG": writer_tag()},
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"docker compose {' '.join(args)} failed:\n{result.stdout}\n{result.stderr}")
    return result.stdout


def writer_tag() -> str:
    """A checksum of every file that goes into the bronze writer's image."""
    files = [REPO_ROOT / name for name in WRITER_IMAGE_FILES]
    for package in ("lake", "source"):
        files += [path for path in (REPO_ROOT / package).rglob("*") if path.is_file()]
    digest = hashlib.sha256()
    for path in sorted(path for path in files if "__pycache__" not in path.parts):
        digest.update(path.relative_to(REPO_ROOT).as_posix().encode())
        digest.update(path.read_bytes())
    return digest.hexdigest()[:12]


def _build_writer_image(settings: StackSettings) -> None:
    """Build only if there is no image with this content yet. Building every time would not be
    harmless: Docker Desktop can give an unchanged build a new id, and Compose would then replace a
    writer that is running well."""
    image = compose(settings, "--profile", "capture", "config", "--images", "bronze-writer")
    names = [name for name in image.split() if "-bronze-writer:" in name]
    exists = subprocess.run(["docker", "image", "inspect", *names], capture_output=True, check=False)
    if exists.returncode != 0:
        compose(settings, "build", "bronze-writer")


def _apply_source_schema(settings: StackSettings) -> None:
    source_setup.create_roles(settings.source)
    source_setup.apply_schema(settings.source)


def _create_change_stream(settings: StackSettings) -> None:
    source_setup.create_publication(settings.source)
    source_setup.create_slot(settings.source)


def _wait_until_debezium_reads(settings: StackSettings) -> None:
    """Wait for the state Postgres reports: a client is reading from the slot."""
    deadline = time.monotonic() + DEBEZIUM_TIMEOUT_SECONDS
    while not source_setup.slot_is_active(settings.source):
        if "debezium" not in compose(settings, "ps", "--services", "--status", "running").split():
            raise RuntimeError(f"Debezium stopped:\n{compose(settings, 'logs', '--tail', '30', 'debezium')}")
        if time.monotonic() > deadline:
            raise TimeoutError(f"Debezium did not start reading in {DEBEZIUM_TIMEOUT_SECONDS} s")
        time.sleep(0.5)
