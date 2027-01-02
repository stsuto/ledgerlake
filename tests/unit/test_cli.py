"""The developer commands build the right tool invocations and pass exit codes on."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import psycopg
import pytest
from pyiceberg.exceptions import CommitFailedException

from lake import cli, stack
from lake.applier import run as cli_run
from lake.applier.assembly import ReusedTransactionId, SourceTransaction
from lake.applier.checkpoint import CheckpointNotCaptured, LedgerBusy
from lake.applier.lock import AnotherRunIsActive
from lake.applier.publish import PublishRejected
from lake.applier.quarantine import Rejected
from lake.applier.resolve import Resolution, ResolveRefused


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
        (ReusedTransactionId(7, [5, 9]), "have the id 7; they end at LSN 5 and 9"),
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


def test_a_published_run_names_what_it_quarantined(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    rejected = Rejected(SourceTransaction(812, 1, ()), "C3", "no such account")
    monkeypatch.setattr(cli, "load_lake_settings", lambda: None)
    monkeypatch.setattr(cli, "connect_catalog", lambda _: None)
    for outcome, words in (
        (cli_run.Outcome.PUBLISHED, "quarantined source transaction 812 (C3): no such account"),
        (cli_run.Outcome.BLOCKED, "would quarantine source transaction 812 (C3): no such account"),
    ):
        result = cli_run.RunResult("id", outcome, 3, quarantined=(rejected,), report=Path("report.md"))
        monkeypatch.setattr(cli, "run", lambda *_, result=result, **__: result)
        cli.main(["run"])
        output = capsys.readouterr().out
        assert f"  {words}\n" in output
        assert "incident report: report.md" in output


@pytest.fixture
def resolve_calls(monkeypatch: pytest.MonkeyPatch) -> list[tuple[int, str, bool]]:
    """What the command asks of `resolve`: the id, the reason, and whether it may write."""
    asked: list[tuple[int, str, bool]] = []

    def resolve(*args: Any, write: bool) -> Resolution:
        source_tx, reason = args[3:]
        asked.append((source_tx, reason, write))
        return Resolution(source_tx, 99, {"journal_lines c": 2}, ["fault:unbalanced:1"])

    monkeypatch.setattr(cli, "load_stack_settings", lambda: SimpleNamespace(lake=None, source=None))
    monkeypatch.setattr(cli, "connect_catalog", lambda _: None)
    monkeypatch.setattr(cli, "resolve", resolve)
    monkeypatch.setattr(
        cli, "show_transaction", lambda _, tx, end_lsn: print(f"rows of {tx} up to {end_lsn}")
    )
    return asked


def test_resolve_with_yes_writes_and_says_what_the_transaction_holds(
    resolve_calls: list[tuple[int, str, bool]], capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["resolve", "--source-tx", "812", "--reason", "why", "--yes"]) == 0
    assert resolve_calls == [(812, "why", True)]
    output = capsys.readouterr().out
    assert "source transaction 812 is resolved" in output
    assert "journal_lines c" in output
    assert "entry with business key 'fault:unbalanced:1'" in output


def test_resolve_without_yes_shows_the_transaction_and_the_command_that_writes(
    resolve_calls: list[tuple[int, str, bool]], capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main(["resolve", "--source-tx", "812", "--reason", "sent by mistake"]) == 0
    assert resolve_calls == [(812, "sent by mistake", False)]
    output = capsys.readouterr().out
    assert "is resolved" not in output
    assert "Nothing was written" in output
    assert "entry with business key 'fault:unbalanced:1'" in output
    assert "rows of 812 up to 99" in output
    assert 'uv run ledgerlake resolve --source-tx 812 --reason "sent by mistake" --yes\n' in output


@pytest.mark.parametrize("reason", ['a "quoted" word', "costs $5", "a `tick`", "50%", "a\\b", "wow!"])
def test_a_reason_that_a_shell_would_change_is_not_put_into_a_command(
    resolve_calls: list[tuple[int, str, bool]], capsys: pytest.CaptureFixture[str], reason: str
) -> None:
    """The command is there to be copied, and a shell must not read anything else in it."""
    assert cli.main(["resolve", "--source-tx", "812", "--reason", reason]) == 0
    output = capsys.readouterr().out
    assert reason not in output
    assert "the same command again, with --yes at its end" in output


@pytest.mark.parametrize(
    "error",
    [
        ResolveRefused("not waiting"),
        AnotherRunIsActive("a run"),
        ReusedTransactionId(1, [5, 9]),
        psycopg.OperationalError("gone"),
    ],
)
def test_a_refused_resolve_is_a_message_and_exits_non_zero(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], error: Exception
) -> None:
    def refuse(*_: Any, **__: Any) -> None:
        raise error

    monkeypatch.setattr(cli, "load_stack_settings", lambda: SimpleNamespace(lake=None, source=None))
    monkeypatch.setattr(cli, "connect_catalog", lambda _: None)
    monkeypatch.setattr(cli, "resolve", refuse)
    for args in ([], ["--yes"]):
        assert cli.main(["resolve", "--source-tx", "1", "--reason", "why", *args]) == 1
        assert str(error) in capsys.readouterr().out


@pytest.mark.parametrize("args", [["--source-tx", "1"], ["--reason", "why"], ["--source-tx", "x"]])
def test_resolve_needs_an_id_and_a_reason(args: list[str]) -> None:
    with pytest.raises(SystemExit):
        cli.main(["resolve", *args])


@pytest.mark.parametrize(
    "kind",
    [
        "unbalanced",
        "missing-account",
        "missing-counters",
        "delete-line",
        "change-type",
        "restore-type",
        "redelivery",
    ],
)
def test_every_fault_has_a_command(monkeypatch: pytest.MonkeyPatch, kind: str) -> None:
    done: list[str] = []
    monkeypatch.setattr(cli, "load_stack_settings", lambda: None)
    monkeypatch.setattr(stack, "fault", lambda _, kind: done.append(kind))
    assert cli.main(["dev", "fault", kind]) == 0
    assert done == [kind]
