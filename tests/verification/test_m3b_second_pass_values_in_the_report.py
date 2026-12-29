"""Milestone 3b, second pass, on the fixes of the verifier's findings 2 and 3 (commit 56c051e).

Finding 3: the command that the report prints to "look at what the source transaction did" cut the
row images off, balances included. The fix selects single fields. No test of the builder's reads
what that command prints, so the first test here does: it takes the command out of the report of a
blocked run and prints its query as `python -m lake.query` would.

Finding 2: text from the source was drawn as markup in the Markdown file. The fix puts a backslash
in front of a bar, a backtick and a bracket. A backslash that is already in the value undoes that:
`\\[` becomes `\\\\[`, which Markdown reads as a backslash and then an open bracket. The second test
counts the backslashes in front of each such character in the file.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyiceberg.catalog import Catalog

from lake.applier import run as run_module
from lake.audit.gate import CheckResult
from lake.audit.incident import Incident, write_report
from lake.catalog import connect_catalog
from lake.query import connect_lake, query
from lake.settings import StackSettings
from lake.tables import LakeNames
from tests.fixtures.recording import bronze_rows
from tests.integration.lakes import fill_bronze, new_lake
from tests.integration.recorded_source import RecordedSource, new_recorded_source
from tests.support import SourceDatabases
from tests.verification.m3b_support import plain_entries, report_of, run_once, unbalance

COMMAND = 'uv run python -m lake.query "'


@pytest.fixture
def catalog(lake_stack: StackSettings) -> Catalog:
    return connect_catalog(lake_stack.lake)


@pytest.fixture
def names(catalog: Catalog) -> LakeNames:
    return new_lake(catalog)


@pytest.fixture
def recorded(
    catalog: Catalog, names: LakeNames, databases: SourceDatabases, monkeypatch: pytest.MonkeyPatch
) -> RecordedSource:
    """An empty Postgres, and in every run of the test a checkpoint that arrives in bronze."""
    recorded = new_recorded_source(catalog, names, databases)
    monkeypatch.setattr(run_module, "take_checkpoint", recorded.take_checkpoint)
    return recorded


def test_the_command_that_shows_a_source_transaction_prints_its_amounts_and_balances_whole(
    lake_stack: StackSettings, catalog: Catalog, names: LakeNames, recorded: RecordedSource
) -> None:
    rows = bronze_rows()
    source_tx = plain_entries(rows)[2]
    unbalance(rows, source_tx)
    recorded.commit(rows)
    fill_bronze(catalog, names, rows)

    report = report_of(run_once(recorded))

    [suspect] = report["source_transactions_to_look_at"]
    assert suspect["source_tx_id"] == source_tx
    command = suspect["show"]
    assert command.startswith(COMMAND)
    assert command.endswith('"')
    with connect_lake(lake_stack.lake) as conn:
        printed = query(conn, command.removeprefix(COMMAND).removesuffix('"'))

    # What a person has to see before a `resolve` that cannot be taken back: every line with its
    # amount, and every account with its balance before and after.
    events = [
        row for row in rows if row["source_tx_id"] == source_tx and row["source_table"] != "_transaction"
    ]
    lines = [json.loads(row["after"]) for row in events if row["source_table"] == "journal_lines"]
    updates = [row for row in events if row["source_table"] == "accounts"]
    assert len(lines) == 2
    assert len(updates) == 2
    for line in lines:
        assert f" {line['amount_minor']} " in printed, printed
        assert f" {line['side']} " in printed, printed
    for update in updates:
        assert f" {json.loads(update['before'])['balance_minor']} " in printed, printed
        assert f" {json.loads(update['after'])['balance_minor']} " in printed, printed
    # DuckDB writes this where it has cut a value off or left a column out.
    assert "…" not in printed, printed


def unescaped(text: str, characters: str) -> list[tuple[int, str]]:
    """Where `text` has one of `characters` that Markdown would read as markup: with no backslash in
    front of it, or with an even number of them, which are then backslashes and nothing more."""
    found = []
    backslashes = 0
    for position, character in enumerate(text):
        if character == "\\":
            backslashes += 1
            continue
        if character in characters and backslashes % 2 == 0:
            found.append((position, character))
        backslashes = 0
    return found


@pytest.mark.parametrize(
    "business_key",
    [
        "[shown as it is](http://example.com/x)",
        "\\[click here\\](http://example.com/x)",
        "http://example.com/x \\`drawn as code\\`",
        "http://example.com/x \\\\[two backslashes\\\\]",
    ],
    ids=["no backslash", "a backslash before each bracket", "a backslash before each backtick", "two"],
)
def test_a_backslash_in_a_value_does_not_take_the_escaping_off(tmp_path: Path, business_key: str) -> None:
    names = LakeNames("_x")
    row = {"business_key": business_key, "copies": 2, "entry_ids": ["a", "b"]}
    incident = Incident(
        run_id="run1",
        names=names,
        reason="failed checks: I3",
        checks=[CheckResult("I3", [row])],
        cursor=1,
        checkpoint_id="c-id",
        checkpoint_lsn=2,
        targets=dict(zip(names.silver, (11, 12, 13), strict=True)),
    )

    text = write_report(incident, tmp_path).read_text(encoding="utf-8")

    [table_row] = [line for line in text.splitlines() if "example.com" in line]
    assert unescaped(table_row, "`[]") == [], table_row
