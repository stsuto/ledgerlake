"""The `ledgerlake` command.

Every developer command is `uv run ledgerlake dev ...`, so that the same line works in
PowerShell and on Linux CI. There is no Makefile.

Milestone 1 has `dev lint` and `dev test`. The stack commands (`dev up`, `dev seed`,
`dev down`, `dev demo`) and the lake commands arrive with the stack in milestone 2.
"""

from __future__ import annotations

import argparse
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

# The two test layers that need the compose stack (SPEC.md, "Testing and CI").
COMPOSE_BACKED_LAYERS = ("tests/integration", "tests/scenarios")


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ledgerlake")
    commands = parser.add_subparsers(dest="command", required=True)

    dev = commands.add_parser("dev", help="developer commands")
    dev_commands = dev.add_subparsers(dest="dev_command", required=True)
    dev_commands.add_parser("lint", help="run ruff and mypy")
    test = dev_commands.add_parser("test", help="run every test layer")
    test.add_argument("--fast", action="store_true", help="leave out the two compose-backed layers")
    test.add_argument("pytest_args", nargs="*", help="passed on to pytest, after `--`")

    args = parser.parse_args(argv)
    if args.dev_command == "lint":
        return lint()
    return run_tests(fast=args.fast, pytest_args=args.pytest_args)


def lint() -> int:
    """Run all three checks even if one fails, so that one run shows everything."""
    steps = [
        ["ruff", "check", "."],
        ["ruff", "format", "--check", "."],
        ["mypy"],
    ]
    return max(_run_module(step) for step in steps)


def run_tests(*, fast: bool, pytest_args: Sequence[str]) -> int:
    command = ["pytest", *pytest_args]
    if fast:
        command += [f"--ignore={layer}" for layer in COMPOSE_BACKED_LAYERS]
    return _run_module(command)


def _run_module(command: Sequence[str]) -> int:
    """Run a tool as `python -m <tool>` with this interpreter, from the repository root.

    `python -m` finds the tool in the project's environment on every platform, with no
    dependence on PATH or on a `.exe` suffix.
    """
    print(f"$ {' '.join(command)}", flush=True)
    return subprocess.run([sys.executable, "-m", *command], cwd=REPO_ROOT, check=False).returncode


if __name__ == "__main__":
    sys.exit(main())
