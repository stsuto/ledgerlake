"""The developer commands build the right tool invocations and pass exit codes on."""

from __future__ import annotations

import subprocess
import sys
from typing import Any

import psycopg
import pytest
from pyiceberg.exceptions import CommitFailedException

from lake import cli, stack
from lake.applier import run as cli_run
from lake.applier.checkpoint import CheckpointNotCaptured, LedgerBusy
from lake.applier.lock import AnotherRunIsActive
from lake.applier.publish import PublishRejected


@pytest.fixture
def calls(monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    """Record the commands instead of running them. Each returns the exit code in `codes`."""
    recorded: list[list[str]] = []

    def fake_run(command: list[str], **kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        assert kwargs["cwd"] == cli.REPO_ROOT
        recorded.append(command)
        code = 3 if command[2:4] == ["ruff", "format"] else 0
        return subprocess.CompletedProcess(command, code)

    monkeypatch.setattr(subprocess, "run", fake_run)
    return recorded


def test_lint_runs_all_three_checks_and_fails_if_one_fails(calls: list[list[str]]) -> None:
    assert cli.main(["dev", "lint"]) == 3
    assert calls == [
        [sys.executable, "-m", "ruff", "check", "."],
        [sys.executable, "-m", "ruff", "format", "--check", "."],
        [sys.executable, "-m", "mypy"],
    ]


def test_test_runs_every_layer(calls: list[list[str]]) -> None:
    assert cli.main(["dev", "test"]) == 0
    assert calls == [[sys.executable, "-m", "pytest"]]


def test_fast_leaves_out_the_two_compose_backed_layers(calls: list[list[str]]) -> None:
    assert cli.main(["dev", "test", "--fast"]) == 0
    assert calls == [
        [
            *(sys.executable, "-m", "pytest", "--ignore=tests/integration", "--ignore=tests/scenarios"),
            *("-m", "not stack"),
        ]
    ]


def test_arguments_after_a_double_dash_go_to_pytest(calls: list[list[str]]) -> None:
    assert cli.main(["dev", "test", "--", "-k", "balanced", "tests/source"]) == 0
    assert calls == [[sys.executable, "-m", "pytest", "-k", "balanced", "tests/source"]]


def test_the_repository_root_is_where_pyproject_is() -> None:
    assert cli.REPO_ROOT.joinpath("pyproject.toml").is_file()


@pytest.mark.parametrize(("outcome", "code"), [("PUBLISHED", 0), ("BLOCKED", 1)])
def test_a_blocked_run_exits_non_zero(monkeypatch: pytest.MonkeyPatch, outcome: str, code: int) -> None:
    result = cli_run.RunResult("id", cli_run.Outcome[outcome], 1, "why")
    monkeypatch.setattr(cli, "load_lake_settings", lambda: None)
    monkeypatch.setattr(cli, "connect_catalog", lambda _: None)
    monkeypatch.setattr(cli, "run", lambda *_, **__: result)
    assert cli.main(["run"]) == code


@pytest.mark.parametrize(("args", "timeout"), [([], 120), (["--checkpoint-timeout", "5"], 5)])
def test_a_checkpoint_that_does_not_arrive_is_a_message_and_not_a_traceback(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], args: list[str], timeout: int
) -> None:
    def never_captured(*_: Any, checkpoint_timeout_seconds: int) -> None:
        raise CheckpointNotCaptured(f"not in bronze after {checkpoint_timeout_seconds} s")

    monkeypatch.setattr(cli, "load_lake_settings", lambda: None)
    monkeypatch.setattr(cli, "connect_catalog", lambda _: None)
    monkeypatch.setattr(cli, "run", never_captured)
    assert cli.main(["run", *args]) == 1
    assert f"not in bronze after {timeout} s" in capsys.readouterr().out


@pytest.mark.parametrize(
    ("error", "text"),
    [
        (AnotherRunIsActive("another run is active"), "run refused: another run is active"),
        (PublishRejected("rejected", ["silver.accounts"]), "At their target: silver.accounts"),
        (LedgerBusy("a session is open"), "run failed: a session is open"),
        (
            psycopg.OperationalError("connection dropped"),
            "run failed: the source database: connection dropped",
        ),
        (CommitFailedException("conflict"), "another process committed to the lake at the same moment"),
    ],
)
def test_a_run_that_could_not_run_says_why_and_exits_non_zero(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], error: Exception, text: str
) -> None:
    def fail(*_: Any, **options: Any) -> None:
        raise error

    monkeypatch.setattr(cli, "load_lake_settings", lambda: None)
    monkeypatch.setattr(cli, "connect_catalog", lambda _: None)
    monkeypatch.setattr(cli, "run", fail)
    assert cli.main(["run"]) == 1
    assert text in capsys.readouterr().out


def test_the_stack_commands_reach_the_stack(monkeypatch: pytest.MonkeyPatch) -> None:
    done: list[tuple[str, Any]] = []
    monkeypatch.setattr(cli, "load_stack_settings", lambda: "settings")
    monkeypatch.setattr(stack, "up", lambda settings: done.append(("up", settings)))
    monkeypatch.setattr(stack, "down", lambda settings: done.append(("down", settings)))
    monkeypatch.setattr(stack, "seed", lambda settings, **options: done.append(("seed", options)))
    for args in (["up"], ["down"], ["seed", "--seed", "7", "--operations", "3"]):
        assert cli.main(["dev", *args]) == 0
    options = {"seed": 7, "connections": 4, "operations": 3, "merchants": 5}
    assert done == [("up", "settings"), ("down", "settings"), ("seed", options)]
