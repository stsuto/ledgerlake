"""Milestone 2, second pass: every test runs in exactly one of the two CI jobs that run tests.

One job runs `dev test --fast`, the other `dev test -- -m stack`. `--fast` leaves two folders out
by path, so a test in one of them that had lost its `stack` marker would run in neither job, and
CI would stay green without it. A test elsewhere that uses the stack without the marker would
start a stack in the job that is meant to have none.

The tests are only collected here, through the same commands, and not run.
"""

from __future__ import annotations

import subprocess
import sys

from lake.settings import REPO_ROOT

FAST_JOB = ("dev", "test", "--fast")
STACK_JOB = ("dev", "test", "--", "-m", "stack")
EVERYTHING = ("dev", "test")


def collected(*command: str) -> list[str]:
    """The ids of the tests that `ledgerlake <command>` would run."""
    separator = () if "--" in command else ("--",)
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "lake.cli",
            *command,
            *separator,
            "--collect-only",
            "-q",
            "-p",
            "no:cacheprovider",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return sorted(line for line in result.stdout.splitlines() if "::" in line)


def test_ci_runs_the_two_commands_this_test_looks_at() -> None:
    workflow = REPO_ROOT.joinpath(".github", "workflows", "ci.yaml").read_text(encoding="utf-8")
    runs = [
        line.split("run:", 1)[1].strip()
        for line in workflow.splitlines()
        if "dev test" in line and "run:" in line
    ]
    assert sorted(runs) == sorted(f"uv run ledgerlake {' '.join(job)}" for job in (FAST_JOB, STACK_JOB))


def test_every_test_runs_in_exactly_one_ci_job() -> None:
    everything = collected(*EVERYTHING)
    fast, with_stack = collected(*FAST_JOB), collected(*STACK_JOB)
    assert len(everything) > 300
    assert set(fast).isdisjoint(with_stack)
    assert sorted(fast + with_stack) == everything, sorted(set(everything) - set(fast) - set(with_stack))


def test_no_test_of_the_fast_job_uses_the_stack() -> None:
    """Asked of pytest itself: `--fixtures-per-test` lists what each test would set up."""
    result = subprocess.run(
        [sys.executable, "-m", "lake.cli", *FAST_JOB, "--", "--fixtures-per-test", "-p", "no:cacheprovider"],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert "fixtures used by" in result.stdout
    assert "lake_stack" not in result.stdout
