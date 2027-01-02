"""The `ledgerlake` command.

Every developer command is `uv run ledgerlake dev ...`, so that the same line works in
PowerShell and on Linux CI. There is no Makefile.

`dev up`, `dev seed`, `dev fault`, `dev demo` and `dev down` run the stack; `init`, `run`, `resolve`
and `query` are the lake's own steps.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from collections.abc import Sequence

import psycopg
from pyiceberg.exceptions import CommitFailedException

from lake import demo, stack
from lake import setup as lake_setup
from lake.applier.assembly import ReusedTransactionId
from lake.applier.checkpoint import TIMEOUT_SECONDS, CheckpointNotCaptured, LedgerBusy
from lake.applier.contracts import shown
from lake.applier.lock import AnotherRunIsActive
from lake.applier.publish import PublishRejected
from lake.applier.resolve import ResolveRefused, resolve
from lake.applier.run import Outcome, run
from lake.audit.incident import transaction_query
from lake.catalog import connect_catalog
from lake.query import connect_lake, print_query, query, use_utf8
from lake.settings import REPO_ROOT as REPO_ROOT
from lake.settings import StackSettings, load_lake_settings, load_stack_settings
from lake.tables import LakeNames
from source.seeder.faults import FAULTS, RESTORE_TYPE
from source.seeder.traffic import DEFAULT_CONNECTIONS

# The two test layers that need the compose stack (SPEC.md, "Testing and CI").
COMPOSE_BACKED_LAYERS = ("tests/integration", "tests/scenarios")

# Text that PowerShell and bash both leave as it is between double quotes.
PLAIN_REASON = re.compile(r"[\w .,:;()/#+-]+", re.ASCII)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="ledgerlake")
    commands = parser.add_subparsers(dest="command", required=True)

    dev = commands.add_parser("dev", help="developer commands")
    dev_commands = dev.add_subparsers(dest="dev_command", required=True)
    dev_commands.add_parser("lint", help="run ruff and mypy")
    test = dev_commands.add_parser("test", help="run every test layer")
    test.add_argument("--fast", action="store_true", help="leave out every test that needs the stack")
    test.add_argument("pytest_args", nargs="*", help="passed on to pytest, after `--`")

    dev_commands.add_parser("up", help="start the stack and set it up; can be run again")
    dev_commands.add_parser("demo", help="start the stack and play the five failure scenarios")
    dev_commands.add_parser("down", help="stop the stack and delete all its volumes")
    seed = dev_commands.add_parser("seed", help="write traffic to the source")
    seed.add_argument("--seed", type=int, help="repeat the plan of an earlier run; random if left out")
    seed.add_argument("--connections", type=int, default=DEFAULT_CONNECTIONS)
    seed.add_argument("--operations", type=int, default=50, help="operations per connection")
    seed.add_argument("--merchants", type=int, default=5)

    fault = dev_commands.add_parser("fault", help="write broken data to the source, or repeat messages")
    fault.add_argument("kind", choices=(*FAULTS, RESTORE_TYPE, stack.REDELIVERY))

    commands.add_parser("init", help="create the lake tables, verify the DuckDB extensions")
    run_command = commands.add_parser("run", help="one applier and audit run")
    run_command.add_argument(
        "--checkpoint-timeout",
        type=int,
        default=TIMEOUT_SECONDS,
        metavar="SECONDS",
        help="how long to wait for a table lock, and for the checkpoint to arrive (default: %(default)s)",
    )

    resolve_command = commands.add_parser("resolve", help="clear a source transaction that blocks every run")
    resolve_command.add_argument("--source-tx", type=int, required=True, metavar="ID")
    resolve_command.add_argument("--reason", required=True, metavar="TEXT")
    resolve_command.add_argument(
        "--yes", action="store_true", help="write it; without this, only show what the transaction holds"
    )

    query_command = commands.add_parser("query", help="one SQL query on the published tables; cannot write")
    query_command.add_argument("sql", help='for example "SELECT count(*) FROM silver.journal_lines"')

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    use_utf8()
    args = build_parser().parse_args(argv)
    if args.command == "init":
        lake_setup.init(load_stack_settings())
        return 0
    if args.command == "run":
        return run_once(checkpoint_timeout=args.checkpoint_timeout)
    if args.command == "resolve":
        return resolve_once(source_tx=args.source_tx, reason=args.reason, yes=args.yes)
    if args.command == "query":
        return print_query(load_lake_settings(), args.sql)
    if args.dev_command == "lint":
        return lint()
    if args.dev_command == "test":
        return run_tests(fast=args.fast, pytest_args=args.pytest_args)
    if args.dev_command == "demo":
        return play_demo()
    if args.dev_command == "up":
        stack.up(load_stack_settings())
    elif args.dev_command == "down":
        stack.down(load_stack_settings())
    elif args.dev_command == "fault":
        stack.fault(load_stack_settings(), args.kind)
    else:
        stack.seed(
            load_stack_settings(),
            seed=args.seed,
            connections=args.connections,
            operations=args.operations,
            merchants=args.merchants,
        )
    return 0


def run_once(*, checkpoint_timeout: int) -> int:
    """One run. The exit code is zero only if it published."""
    catalog = connect_catalog(load_lake_settings())
    # Each of these messages says what to look at; a traceback would only hide it.
    try:
        result = run(catalog, LakeNames(), checkpoint_timeout_seconds=checkpoint_timeout)
    except AnotherRunIsActive as error:
        print(f"run refused: {error}")
        return 1
    except (CheckpointNotCaptured, LedgerBusy, ReusedTransactionId) as error:
        print(f"run failed: {error}")
        return 1
    except psycopg.OperationalError as error:
        print(f"run failed: the source database: {error}")
        return 1
    except CommitFailedException as error:
        # Two runs overlap when one has lost its lock. Every commit is made on the metadata the run
        # has loaded, so the late one fails and changes nothing. If a publish had begun, the next
        # run finishes it.
        print("run failed: another process committed to the lake at the same moment. Run it again.")
        print(f"  {error}")
        return 1
    except PublishRejected as error:
        moved = ", ".join(error.published)
        print(f"run stopped in the middle of a publish; a person has to look. At their target: {moved}")
        print(f"  {error}")
        return 1
    print(f"run {result.run_id}: {result.outcome.value}, {result.transactions} source transactions")
    if result.reason:
        print(f"  {result.reason}")
    if result.report:
        print(f"  incident report: {result.report}")
    for item in result.quarantined:
        # Of a blocked run they are not in quarantine yet: the next run decides again.
        verb = "quarantined" if result.outcome is Outcome.PUBLISHED else "would quarantine"
        print(
            f"  {verb} source transaction {item.transaction.source_tx_id} ({item.rejected_by}): {item.reason}"
        )
    return 1 if result.outcome is Outcome.BLOCKED else 0


def resolve_once(*, source_tx: int, reason: str, yes: bool) -> int:
    """Without `yes`, show the transaction and write nothing. The id is typed by hand and the write
    cannot be taken back, so a person sees first which transaction it is."""
    settings = load_stack_settings()
    catalog = connect_catalog(settings.lake)
    try:
        resolution = resolve(catalog, LakeNames(), settings.source, source_tx, reason, write=yes)
    except (ResolveRefused, AnotherRunIsActive, ReusedTransactionId) as error:
        print(f"resolve refused: {error}")
        return 1
    except psycopg.OperationalError as error:
        print(f"resolve failed: the source database: {error}")
        return 1
    if yes:
        print(f"source transaction {source_tx} is resolved; the next run moves it to quarantine. It holds:")
    else:
        print(f"source transaction {source_tx} is waiting to be applied. It holds:")
    for change, count in sorted(resolution.changes.items()):
        print(f"  {change:<20} {count}")
    for key in resolution.business_keys:
        print(f"  entry with business key {shown(key)}")
    if not yes:
        show_transaction(settings, source_tx, resolution.end_lsn)
        print("Nothing was written. A resolution cannot be taken back: the next run would put all of this")
        print("into quarantine for good. If that is right:")
        if PLAIN_REASON.fullmatch(reason):
            print(f'  uv run ledgerlake resolve --source-tx {source_tx} --reason "{reason}" --yes')
        else:
            print("  the same command again, with --yes at its end")
    return 0


def show_transaction(settings: StackSettings, source_tx: int, end_lsn: int) -> None:
    """Its amounts and balances, as a table: the numbers by which a person decides."""
    with connect_lake(settings.lake) as conn:
        print(query(conn, transaction_query(LakeNames(), source_tx, end_lsn)))


def play_demo() -> int:
    try:
        demo.play(load_stack_settings())
    except (demo.DemoStopped, TimeoutError, CheckpointNotCaptured, LedgerBusy, AnotherRunIsActive) as error:
        print(f"\ndemo stopped: {error}")
        print("If the stack held a blocked source transaction before, start from an empty one:")
        print("`uv run ledgerlake dev down`, then the demo again.")
        return 1
    return 0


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
        # Tests elsewhere that use the stack, such as the verifier's: tests/conftest.py marks them.
        command += ["-m", "not stack"]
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
