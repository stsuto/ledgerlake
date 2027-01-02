"""`ledgerlake dev demo`: the first five failure scenarios of SPEC.md, played on the real stack.

Each step is a command that a person could type, run in a process of its own and printed with its
output. After each scenario the demo compares Postgres and the lake with the result that the spec
expects, and stops at the first difference. It never prints a success that it has not looked at.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any

from pyiceberg.catalog import Catalog

from lake import crashpoints, stack
from lake.applier.checkpoint import TIMEOUT_SECONDS, take_checkpoint, wait_for_checkpoint
from lake.applier.lock import run_lock
from lake.applier.quarantine import quarantined_events
from lake.applier.resolve import resolutions
from lake.applier.run_records import BLOCKED, COMPLETE, Record, complete_runs, latest_cursor, records
from lake.bronze.progress import wait_until_bronze_has_every_message
from lake.catalog import connect_catalog
from lake.settings import REPO_ROOT, StackSettings
from lake.tables import LakeNames
from source.connection import APP, RUN, connect

NAMES = LakeNames()

# The balances of the platform's EUR accounts, added up from the journal lines. `{at}` is empty for
# the published lines of now, or names the snapshot of an earlier run.
BALANCES = (
    "SELECT a.code, sum(CASE WHEN l.side = a.normal_side THEN l.amount_minor ELSE -l.amount_minor END) "
    "AS balance_minor FROM silver.journal_lines AS l{at} JOIN silver.accounts AS a ON a.id = l.account_id "
    "WHERE a.merchant_id IS NULL AND a.currency = 'EUR' GROUP BY a.code ORDER BY a.code"
)


class DemoStopped(Exception):
    """Something was not as the spec expects."""


def play(settings: StackSettings) -> None:
    started = time.monotonic()
    command("dev", "up")
    catalog = connect_catalog(settings.lake)

    heading("Scenario 1: events delivered twice")
    first_run = delivered_twice(settings, catalog)
    heading("Scenario 2: the bronze writer is killed right after its commit")
    writer_killed(settings, catalog)
    heading("Scenario 3: an unbalanced entry in the source")
    unbalanced_entry(settings, catalog)
    heading("Scenario 4: a journal line on an account that does not exist")
    malformed_row(settings, catalog)
    heading("Scenario 5: query the past")
    query_the_past(settings, catalog, first_run)

    print(f"\nAll five scenarios went as SPEC.md expects, in {time.monotonic() - started:.0f} s.")
    print("The stack is still running. Look around with `uv run ledgerlake query`, and remove it with")
    print("`uv run ledgerlake dev down`.")


def delivered_twice(settings: StackSettings, catalog: Catalog) -> Record:
    """Returns the record of its first run, which scenario 5 goes back to."""
    command("dev", "seed", "--operations", "10")
    # The copies are made from what is in Kafka, so the traffic has to be there first.
    say("Wait until all of it is in bronze, and then send every message again:")
    wait_until_captured(settings, catalog)
    command("dev", "fault", "redelivery")
    wait_until_bronze_has_every_message(settings.lake.kafka_bootstrap, catalog)
    copies = copies_in_bronze(catalog)
    fact = f"bronze holds every change at least twice: {copies.total()} rows for {len(copies)} changes"
    expect(min(copies.values()) >= 2, fact)

    command("run")
    record = last_record(catalog, COMPLETE)
    silver_is_the_source(settings, catalog)

    say("The same again, after the run that applied them:")
    before = main_snapshots(catalog)
    command("dev", "fault", "redelivery")
    wait_until_bronze_has_every_message(settings.lake.kafka_bootstrap, catalog)
    more = copies_in_bronze(catalog)
    expect(all(more[change] > copies[change] for change in copies), "bronze has got more copies of each")
    command("run")
    last_record(catalog, COMPLETE)
    expect(main_snapshots(catalog) == before, "no silver table has moved")
    silver_is_the_source(settings, catalog)
    return record


def writer_killed(settings: StackSettings, catalog: Catalog) -> None:
    say("Stop the writer's container, and write traffic that it does not see:")
    stack.compose(settings, "--profile", "capture", "stop", "bronze-writer")
    try:
        before = len(offsets_in_bronze(catalog))
        command("dev", "seed", "--operations", "10")
        say("Start a writer that dies between its Iceberg commit and its next poll:")
        # The same program as in the container, here so that its exit code can be seen.
        killed = subprocess.run(
            [sys.executable, "-m", "lake.bronze.writer"],
            cwd=REPO_ROOT,
            env={**os.environ, **settings.env, crashpoints.VARIABLE: "bronze.after_commit"},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            encoding="utf-8",
            timeout=TIMEOUT_SECONDS,
            check=False,
        )
        # Without what Arrow adds about a process that ends so abruptly.
        lines = killed.stdout.splitlines()
        print("\n".join(line for line in lines if line.startswith(("bronze writer:", "crash point"))))
        expect(killed.returncode == crashpoints.EXIT_CODE, "the writer died at its crash point")
        expect(len(offsets_in_bronze(catalog)) > before, "its last batch is in bronze")
    finally:
        # Also if something went wrong, so that the stack is not left without a writer.
        say("Start the container again. It reads from the table how far the dead writer got:")
        stack.compose(settings, "--profile", "capture", "up", "-d", "bronze-writer")
    command("run")
    offsets = offsets_in_bronze(catalog)
    repeated = [position for position, count in Counter(offsets).items() if count > 1]
    expect(not repeated, f"no (topic, partition, offset) is in bronze twice, of {len(offsets)}")
    silver_is_the_source(settings, catalog)


def unbalanced_entry(settings: StackSettings, catalog: Catalog) -> None:
    before = main_snapshots(catalog)
    command("dev", "fault", "unbalanced")
    output = command("run", exit_code=1)
    record = last_record(catalog, BLOCKED)
    results = json.loads(record["check_results"])
    failed = [check for check, offending in results.items() if offending]
    expect(failed == ["I1", "I6"], "I1 and I6 failed")
    expect({"I7", "S2"} <= results.keys(), "I7 and S2 ran, and passed")
    expect(main_snapshots(catalog) == before, "no silver table has moved")

    report = incident_report(output)
    [suspect] = report["source_transactions_to_look_at"]
    source_tx = suspect["source_tx_id"]
    say(f"The incident report names source transaction {source_tx}. Look at it first:")
    clear = ("resolve", "--source-tx", str(source_tx), "--reason", "debits and credits differ")
    known = resolutions(catalog, NAMES)
    command(*clear)
    expect(resolutions(catalog, NAMES) == known, "`resolve` without --yes has written nothing")
    command(*clear, "--yes")
    command("run")
    record = last_record(catalog, COMPLETE)
    expect(json.loads(record["quarantined_source_txs"]) == [source_tx], "the entry is in quarantine")
    silver_is_the_source(settings, catalog)


def malformed_row(settings: StackSettings, catalog: Catalog) -> None:
    command("dev", "fault", "missing-account")
    command("dev", "seed", "--operations", "5")
    before = main_snapshots(catalog)
    output = command("run")
    record = last_record(catalog, COMPLETE)
    expect(len(json.loads(record["quarantined_source_txs"])) == 1, "one source transaction is in quarantine")
    expect("(C3)" in output, "check C3 rejected it")
    expect(main_snapshots(catalog) != before, "the rest of the run is published")
    silver_is_the_source(settings, catalog)


def query_the_past(settings: StackSettings, catalog: Catalog, first_run: Record) -> None:
    say("What is published now:")
    now = balances_shown(command("query", BALANCES.format(at="")))
    snapshot = first_run["lines_snapshot_id"]
    say(f"And after the first run of this demo, whose lines are snapshot {snapshot}:")
    then = balances_shown(command("query", BALANCES.format(at=f" AT (VERSION => {snapshot})")))

    # The numbers on the screen are the ones compared, and not others that are read for the purpose.
    expect(then != now, "the balances have changed since")
    for run, shown, words in (
        (records(catalog, NAMES)[-1], now, "of now are those that Postgres had at the latest run"),
        (first_run, then, "of then are those that Postgres had at the first run"),
    ):
        source = balances_at_checkpoint(settings, run)
        expect(
            all(shown.get(code, 0) == balance for code, balance in source.items()),
            f"the balances {words}",
        )


# --- what the scenarios share


def command(*args: str, exit_code: int = 0) -> str:
    """Run `uv run ledgerlake <args>` and print it line by line. Returns the output."""
    typed = " ".join(f'"{arg}"' if " " in arg else arg for arg in args)
    print(f"\n> uv run ledgerlake {typed}", flush=True)
    lines = []
    with subprocess.Popen(
        [sys.executable, "-m", "lake.cli", *args],
        cwd=REPO_ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
    ) as process:
        assert process.stdout is not None
        for line in process.stdout:
            print(line, end="", flush=True)
            lines.append(line)
    if process.returncode != exit_code:
        raise DemoStopped(f"`ledgerlake {args[0]}` exited with {process.returncode} and not with {exit_code}")
    return "".join(lines)


def heading(text: str) -> None:
    print(f"\n\n=== {text}", flush=True)


def say(text: str) -> None:
    print(f"\n{text}", flush=True)


def expect(true: bool, fact: str) -> None:
    if not true:
        raise DemoStopped(f"this is not so: {fact}")
    print(f"  ok: {fact}", flush=True)


def wait_until_captured(settings: StackSettings, catalog: Catalog) -> None:
    """Wait until everything that Postgres has committed is in bronze, the way a run does it: with a
    checkpoint. The next run passes over it like over that of a run that died."""
    with run_lock(settings.source) as conn:
        checkpoint = take_checkpoint(conn)
        wait_for_checkpoint(catalog, NAMES, checkpoint, latest_cursor(catalog, NAMES), TIMEOUT_SECONDS)


def last_record(catalog: Catalog, state: str) -> Record:
    record = records(catalog, NAMES)[-1]
    expect(record["state"] == state, f"the run is recorded as {state}")
    return record


def main_snapshots(catalog: Catalog) -> tuple[int, ...]:
    """What readers of `main` see."""
    current = [catalog.load_table(name).current_snapshot() for name in NAMES.silver]
    return tuple(snapshot.snapshot_id for snapshot in current if snapshot is not None)


def incident_report(output: str) -> dict[str, Any]:
    """The JSON file next to the report that the run named."""
    [path] = [line.split(": ", 1)[1] for line in output.splitlines() if "incident report: " in line]
    report: dict[str, Any] = json.loads(Path(path).with_suffix(".json").read_text(encoding="utf-8"))
    return report


def copies_in_bronze(catalog: Catalog) -> Counter[tuple[Any, ...]]:
    """How often bronze holds each change, by what identifies it in the source."""
    return Counter(_bronze(catalog, ("source_table", "op", "key", "lsn")))


def offsets_in_bronze(catalog: Catalog) -> list[tuple[Any, ...]]:
    return _bronze(catalog, ("topic", "partition", "offset"))


def _bronze(catalog: Catalog, fields: tuple[str, ...]) -> list[tuple[Any, ...]]:
    rows = catalog.load_table(NAMES.bronze_events).scan(selected_fields=fields).to_arrow().to_pylist()
    return [tuple(row[field] for field in fields) for row in rows]


def silver_is_the_source(settings: StackSettings, catalog: Catalog) -> None:
    """Every entry and every line of Postgres is in silver once, except those in quarantine. Quarantine
    counts in both directions: silver still has a row whose delete is there."""
    rejected = quarantined_events(catalog, NAMES, complete_runs(catalog, NAMES))
    with connect(settings.source, APP) as conn:
        for table, silver in (
            ("journal_entries", NAMES.silver_entries),
            ("journal_lines", NAMES.silver_lines),
        ):
            source = {row[0] for row in conn.execute(f"SELECT id::text FROM {table}".encode())}
            changes = [event for event in rejected if event.source_table == table]
            inserted = {str(event.after["id"]) for event in changes if event.op == "c" and event.after}
            deleted = {str(event.before["id"]) for event in changes if event.op == "d" and event.before}
            ids = catalog.load_table(silver).scan(selected_fields=("id",)).to_arrow()["id"].to_pylist()
            fact = f"{silver} has each of the {len(source)} rows of Postgres once"
            if inserted:
                fact += f", except the {len(inserted)} in quarantine"
            if kept := deleted - inserted:
                fact += f", and {len(kept)} whose delete is in quarantine"
            expect(sorted(map(str, ids)) == sorted((source - inserted) | kept), fact)


def balances_shown(output: str) -> dict[str, int]:
    """The rows of the table that the query in BALANCES has printed."""
    return {code: int(balance) for code, balance in re.findall(r"│ (\w+) +│ +(-?\d+) │", output)}


def balances_at_checkpoint(settings: StackSettings, run: Record) -> dict[str, int]:
    """What Postgres said at that run about the same accounts: the run wrote it into its checkpoint.
    Without degraded accounts, whose entries silver does not have."""
    with connect(settings.source, RUN) as conn:
        rows = conn.execute(
            "SELECT a.code, (c.balances ->> a.id::text)::bigint FROM source_checkpoints c, accounts a "
            "WHERE c.id = %s AND a.merchant_id IS NULL AND a.currency = 'EUR' AND a.id <> ALL(%s)",
            (run["checkpoint_id"], json.loads(run["degraded_accounts"])),
        ).fetchall()
    return dict(rows)
