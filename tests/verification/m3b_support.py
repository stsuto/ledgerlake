"""What the verifier's tests of milestone 3b share. Not a test file.

The tests run `lake.applier.run.run` on a lake of their own (`LakeNames` with a suffix) that is fed
with the recorded stream, against a real Postgres that holds what the stream committed. A fault is
then written twice, as it would be in the real pipeline: to Postgres, by SQL, and to the test's
bronze, as the change events that Debezium would send for that SQL.
"""

from __future__ import annotations

import itertools
import json
import re
from typing import Any

import psycopg
from pyiceberg.catalog import Catalog

from lake.applier.resolve import resolve
from lake.applier.run import Outcome, RunResult, run
from lake.applier.run_records import COMPLETE, records
from lake.bronze.envelope import MARKER_TABLE, to_row
from lake.tables import LakeNames
from lake.topics import PREFIX, TRANSACTION_TOPIC
from source.connection import connect
from tests.fixtures.recording import NOW
from tests.integration.lakes import fill_bronze, published
from tests.integration.recorded_source import RecordedSource
from tests.support import SUPERUSER

Row = dict[str, Any]
Rows = list[Row]
# (source table, op, old row image, new row image)
Change = tuple[str, str, Row | None, Row | None]

# Above the recorded transaction ids and above the ids that `RecordedSource` gives its checkpoints.
TX_IDS = itertools.count(5_000_000)
OFFSETS = itertools.count(5_000_000)
TS_MS = 1_798_460_000_000


def run_once(recorded: RecordedSource) -> RunResult:
    return run(recorded.catalog, recorded.names, recorded.settings, checkpoint_timeout_seconds=5)


def image(row: Row) -> Row:
    after: Row = json.loads(row["after"])
    return after


def entry_rows(rows: Rows) -> Rows:
    return [row for row in rows if row["source_table"] == "journal_entries"]


def in_commit_order(rows: Rows) -> list[int]:
    """The transaction ids of `rows`, by the LSN of their END markers."""
    return [tx for _, tx in sorted({(row["lsn"], row["source_tx_id"]) for row in rows if row["op"] == "END"})]


def plain_entries(rows: Rows) -> list[int]:
    """The source transactions that post an entry which is no reversal and which no reversal names,
    in commit order. Breaking one of them breaks no other."""
    images = {row["source_tx_id"]: image(row) for row in entry_rows(rows)}
    reversed_ids = {found["reverses_entry_id"] for found in images.values()}
    return [
        tx
        for tx in in_commit_order(rows)
        if tx in images and not images[tx]["reverses_entry_id"] and images[tx]["id"] not in reversed_ids
    ]


def entry_of(rows: Rows, source_tx_id: int) -> Row:
    return next(image(row) for row in entry_rows(rows) if row["source_tx_id"] == source_tx_id)


def lines_of(rows: Rows, entry_id: str) -> Rows:
    """The row images of an entry's lines, in the order of their ids."""
    lines = [image(row) for row in rows if row["source_table"] == "journal_lines"]
    return sorted((line for line in lines if line["entry_id"] == entry_id), key=lambda line: line["id"])


def newest_account(rows: Rows, account_id: int) -> Row:
    """The newest recorded row image of an account: what Postgres holds after `commit(rows)`."""
    images = [(row["lsn"], image(row)) for row in rows if row["source_table"] == "accounts" and row["after"]]
    return max((found for found in images if found[1]["id"] == account_id), key=lambda found: found[0])[1]


def change_recorded_image(rows: Rows, source_tx_id: int, table: str, **values: Any) -> None:
    """Change one row that the source transaction inserted, in the recording, before both Postgres
    and bronze are filled from it."""
    row = next(row for row in rows if (row["source_tx_id"], row["source_table"]) == (source_tx_id, table))
    row["after"] = json.dumps(image(row) | values)


def unbalance(rows: Rows, source_tx_id: int) -> None:
    """One more unit on the first line of the transaction's entry, and on every later balance of
    that line's account: the counters match the lines, and only the entry is wrong."""
    line = next(
        row for row in rows if (row["source_tx_id"], row["source_table"]) == (source_tx_id, "journal_lines")
    )
    found = image(line)
    line["after"] = json.dumps(found | {"amount_minor": found["amount_minor"] + 1})
    updates = [
        row for row in rows if row["source_table"] == "accounts" and image(row)["id"] == found["account_id"]
    ]
    changed = next(row["lsn"] for row in updates if row["source_tx_id"] == source_tx_id)
    for row in updates:
        for side in ("before", "after"):
            if row[side] and (row["lsn"] > changed or (row["lsn"] == changed and side == "after")):
                account = json.loads(row[side])
                account["balance_minor"] += 1 if found["side"] == account["normal_side"] else -1
                row[side] = json.dumps(account)


def write_to_source(recorded: RecordedSource, *statements: tuple[str, tuple[Any, ...]]) -> None:
    """One source transaction of a superuser that has switched the triggers off, as the fault
    sessions of SPEC.md do. CHECK and UNIQUE constraints still hold."""
    with connect(recorded.settings, SUPERUSER) as conn:
        conn.execute("SET LOCAL session_replication_role = replica")
        for statement, parameters in statements:
            done: psycopg.Cursor[Any] = conn.execute(statement.encode(), parameters)
            assert done.rowcount == 1, f"{statement} {parameters} changed {done.rowcount} rows"


def deliver(recorded: RecordedSource, changes: list[Change]) -> int:
    """Put one source transaction into the test's bronze, as change capture would deliver it: its
    change events and its END marker, just past the last commit that bronze knows. Returns its id."""
    bronze = recorded.catalog.load_table(recorded.names.bronze_events)
    known = bronze.scan(selected_fields=("op", "lsn")).to_arrow().to_pylist()
    last = max((row["lsn"] for row in known if row["op"] == "END"), default=0)
    tx_id = next(TX_IDS)
    rows = []
    for number, (table, op, before, after) in enumerate(changes, start=1):
        key = {"id": (after or before or {}).get("id")}
        value = {
            "op": op,
            "source": {"table": table, "lsn": last + number, "txId": tx_id, "ts_ms": TS_MS},
            "before": before,
            "after": after,
        }
        rows.append(_bronze_row(f"{PREFIX}.public.{table}", key, value))
    marker_id = f"{tx_id}:{last + len(changes) + 1}"
    end = {"status": "END", "id": marker_id, "event_count": len(changes), "ts_ms": TS_MS}
    rows.append(_bronze_row(TRANSACTION_TOPIC, {"id": marker_id}, end))
    fill_bronze(recorded.catalog, recorded.names, rows)
    return tx_id


def _bronze_row(topic: str, key: Row, value: Row) -> Row:
    return to_row(
        topic=topic,
        partition=0,
        offset=next(OFFSETS),
        key=json.dumps(key, separators=(",", ":")).encode(),
        value=json.dumps(value).encode(),
        batch_id="verifier",
        ingested_at=NOW,
    )


def without(rows: Rows, source_tx_ids: set[int]) -> Rows:
    """The stream as if change capture had lost these source transactions: no event, no marker."""
    return [row for row in rows if row["source_tx_id"] not in source_tx_ids]


def report_of(result: RunResult) -> Row:
    """The JSON file of the incident report of a blocked run."""
    assert result.outcome is Outcome.BLOCKED, "the run published"
    assert result.report is not None, f"blocked without a report: {result.reason}"
    report: Row = json.loads(result.report.with_suffix(".json").read_text(encoding="utf-8"))
    return report


def failed_check(report: Row, check: str) -> Row:
    by_check: dict[str, Row] = {found["check"]: found for found in report["failed_checks"]}
    assert check in by_check, f"{check} did not fail; failed: {sorted(by_check)}"
    return by_check[check]


def commands_to_resolve(report: Row) -> list[int]:
    """The source transactions of every `ledgerlake resolve` command that the report prints for a
    failed check, each once, in the order of the report."""
    found: list[int] = []
    for check in report["failed_checks"]:
        for command in check["resolve_commands"]:
            match = re.fullmatch(r'uv run ledgerlake resolve --source-tx (\d+) --reason "\.\.\."', command)
            assert match, f"not a resolve command: {command}"
            if int(match[1]) not in found:
                found.append(int(match[1]))
    return found


def do_what_the_report_says(recorded: RecordedSource, report: Row) -> list[int]:
    """Run every `resolve` command of the report, as a person who trusts it would."""
    source_txs = commands_to_resolve(report)
    for source_tx in source_txs:
        resolve(recorded.catalog, recorded.names, recorded.settings, source_tx, "the report said so")
    return source_txs


def describe(result: RunResult) -> str:
    """Why a run was blocked, for the message of a failed assertion."""
    if result.outcome is Outcome.PUBLISHED:
        return "published"
    if result.report is None:
        return f"blocked: {result.reason}"
    report = report_of(result)
    checks = {
        found["check"]: (found["can_resolve"], [row["row"] for row in found["offending"]][:5])
        for found in report["failed_checks"]
    }
    return f"blocked: {result.reason}; {checks}"


def silver_entry_ids(catalog: Catalog, names: LakeNames) -> set[str]:
    return {row["id"] for row in published(catalog, names.silver_entries)}


def counted_quarantine(catalog: Catalog, names: LakeNames) -> Rows:
    """The rows of `quarantine.rejected_events` that count: those of runs that completed."""
    complete = {row["run_id"] for row in records(catalog, names) if row["state"] == COMPLETE}
    rows: Rows = catalog.load_table(names.rejected_events).scan().to_arrow().to_pylist()
    return [row for row in rows if row["run_id"] in complete]


def events_of(rows: Rows, source_tx_id: int) -> int:
    """How many change events a recorded source transaction has."""
    return sum(
        1 for row in rows if row["source_tx_id"] == source_tx_id and row["source_table"] != MARKER_TABLE
    )
