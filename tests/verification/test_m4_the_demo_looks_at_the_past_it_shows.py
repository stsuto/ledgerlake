"""Milestone 4, scenario 5 in the demo: "it cannot tell a success that did not happen" (SPEC.md,
"Failure scenarios the demo must show").

The demo shows two tables: the balances of now, and the balances at the snapshot of its first run,
each printed by `ledgerlake query`. It then says "ok: the balances have changed since". What it
compares for that are numbers that it reads for itself, with another query and not through the
command. The two tables on the screen are compared with nothing.

So the fault here is in the command: `ledgerlake query` reads the lines of now, whatever snapshot is
asked for. The demo then prints the same table twice. It must not go on to say that the balances
have changed, and that all five scenarios went as the spec expects.

The fault is put in from outside, without a change to the code: a `sitecustomize` module on
PYTHONPATH, which Python imports at the start of every process, replaces `lake.query.query` with one
that drops the `AT (VERSION => ...)` clause. The demo's own processes inherit the variable.

On `fault_stack`, because the demo puts two source transactions into quarantine.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from lake.settings import StackSettings
from tests.integration.pipeline import ledgerlake

THE_QUERY_COMMAND_IGNORES_THE_SNAPSHOT = """\
import re

import lake.query

_query = lake.query.query


def query(conn, sql):
    return _query(conn, re.sub(r" AT \\(VERSION => \\d+\\)", "", sql))


lake.query.query = query
"""


def tables_shown(output: str) -> list[str]:
    """Each table that a `query` command printed, from its top border to its bottom one."""
    return re.findall(r"^┌.*?^└[^\n]*$", output, re.MULTILINE | re.DOTALL)


def test_the_demo_stops_when_its_query_of_the_past_shows_the_present(
    fault_stack: StackSettings, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "sitecustomize.py").write_text(THE_QUERY_COMMAND_IGNORES_THE_SNAPSHOT, encoding="utf-8")
    # `ledgerlake` passes the environment of this process on, and the demo passes its own on.
    monkeypatch.setenv("PYTHONPATH", str(tmp_path))

    # Exit code 1: the past that the demo showed is not the past.
    output = ledgerlake(fault_stack, "dev", "demo", exit_code=1)

    scenario_5 = output.split("=== Scenario 5")[1]
    tables = tables_shown(scenario_5)
    assert len(tables) >= 2, "the demo did not show the balances of now and of then"
    assert len(set(tables)) == 1, "the fault was not put in: the tables differ"
    assert "ok: the balances have changed since" not in scenario_5
    assert "All five scenarios" not in output
    assert "Traceback" not in output
