"""The Markdown file of an incident report, made from the content of the JSON file.

It starts with the conclusion: what failed, and what to do now. The rest is there to check it.
"""

from __future__ import annotations

import html
import re
from collections.abc import Sequence
from typing import Any

from lake.audit.findings import SOURCE_CHECKS, CanResolve, in_words
from lake.audit.source_schema import CHECK as SCHEMA_CHECK

# How much of a long list the text shows. The JSON file has all of it.
MAX_ROWS = 20

RUN_AGAIN = "uv run ledgerlake run"
PIPELINE_LOGS = "docker compose --profile capture logs --tail 100 debezium bronze-writer"
SLOT = (
    "docker compose exec -T source-db psql -U postgres -d ledger -c "
    '"SELECT slot_name, active, confirmed_flush_lsn FROM pg_replication_slots"'
)


def markdown(report: dict[str, Any]) -> str:
    failed = report["failed_checks"]
    parts = [
        f"# Run {report['run_id']} was blocked: {_names(failed)} failed",
        "`main` has not moved. Readers of silver see what they saw before the run.",
        *_conclusion(report),
        "## Failed checks",
        *(part for check in failed for part in _failed_check(check)),
        "## What to do next",
        _next_steps(report),
        "## Where to look",
        *_where(report),
        "## The offending rows again",
        "Each command returns the rows that its check found. Run it in the root of the repository.",
        *(part for check in failed for part in (f"### {check['check']} again", _code(check["command"]))),
    ]
    return "\n\n".join(parts) + "\n"


def _conclusion(report: dict[str, Any]) -> list[str]:
    failed = report["failed_checks"]
    candidates = report["source_transactions_to_look_at"]
    if not candidates:
        # A row that was applied twice explains the other failures, so it comes first.
        cause = next((check for check in failed if check["check"] == "I8"), failed[0])
        return [f"**What to do:** `resolve` cannot clear this. {cause['why']}"]
    stay = [check for check in failed if not check["resolvable"]]
    if stay:
        start = (
            f"`resolve` can clear only a part of this. {_names(stay)} will still fail, and every run is "
            "blocked until that is solved too."
        )
    else:
        start = "`resolve` can clear this."
    # The one that most of the failed checks lead to is the one to begin with.
    first = [found for found in candidates if len(found["checks"]) == len(candidates[0]["checks"])]
    if len(first) > 1:
        ids = ", ".join(_capped([str(found["source_tx_id"]) for found in first]))
        look = f"Look at source transactions {ids}. Each failed check says which of them to clear."
        return [f"**What to do:** {start} {look}"]
    [suspect] = first
    checks = in_words(suspect["checks"])
    look = f"Look at source transaction {suspect['source_tx_id']}, which is behind {checks}."
    return [
        f"**What to do:** {start} {look} This shows what it holds, and names the command that writes:",
        _code(suspect["resolve"]),
        "If the transaction is wrong, use that command, which has `--yes` at its end. Then run again:",
        _code(RUN_AGAIN),
    ]


def _failed_check(check: dict[str, Any]) -> list[str]:
    parts = [
        f"### {check['check']}",
        f"The rule: {check['rule']}",
        f"Offending rows: {len(check['offending'])}.",
        _offending_table(check),
        f"**Can `resolve` clear it?** {check['can_resolve'].capitalize()}. {check['why']}",
    ]
    if check["resolve_commands"]:
        parts.append(_code("\n".join(_capped(check["resolve_commands"]))))
    return parts


def _offending_table(check: dict[str, Any]) -> str:
    offending = check["offending"]
    columns = list(offending[0]["row"])
    rows = [[found["row"][column] for column in columns] for found in offending]
    # Not for the checks that look at the schema or at silver as a whole: "none" would be misleading.
    if check["check"] not in (SCHEMA_CHECK, *SOURCE_CHECKS):
        columns.append("source transactions")
        for row, found in zip(rows, offending, strict=True):
            row.append(found["source_transactions"] or "none of this run")
    return _table(columns, rows)


def _where(report: dict[str, Any]) -> list[str]:
    parts = [
        _table(
            ["", ""],
            [
                ["Run", report["run_id"]],
                ["Reason", report["reason"]],
                ["Checkpoint", report["checkpoint_id"] or "none was written"],
                ["Started after LSN", report["started_after_lsn"]],
                ["Read up to LSN", report["read_up_to_lsn"] or "bronze was not read"],
                ["Checks that passed", report["passed_checks"] or "none"],
            ],
        )
    ]
    if report["branch"]:
        table, snapshot = next(iter(report["snapshots"].items()))
        parts += [
            f"What the run wrote is on the branch `{report['branch']}` of each silver table:",
            _table(["Table", "Snapshot"], [list(item) for item in report["snapshots"].items()]),
            "The next run drops the branches when it starts. The snapshots stay readable by id:",
            _code(f'uv run python -m lake.query "SELECT * FROM {table} AT (VERSION => {snapshot})"'),
        ]
    else:
        parts.append("There is no branch and no snapshot: the run was blocked before it wrote to silver.")
    if report["quarantined"]:
        rows = [[row["source_tx_id"], row["rejected_by"], row["reason"]] for row in report["quarantined"]]
        parts += [
            "The run set these source transactions aside for quarantine. That does not count until a run "
            "completes; the next one judges them again:",
            _table(["Source transaction", "Rejected by", "Reason"], rows),
        ]
    if report["degraded_accounts"]:
        accounts = ", ".join(_capped([str(account) for account in report["degraded_accounts"]]))
        parts.append(f"Degraded accounts, which I5 and S2 skip: {accounts}.")
    return parts


def _next_steps(report: dict[str, Any]) -> str:
    failed = {check["check"]: check["can_resolve"] for check in report["failed_checks"]}
    steps = []
    if report["source_transactions_to_look_at"]:
        first = report["source_transactions_to_look_at"][0]
        steps += [
            f"Look at what the source transaction did. For {first['source_tx_id']}:\n\n"
            + _code(first["show"]),
            "If it is wrong, clear it with `resolve` and say why. It writes only with `--yes`. The next "
            "run puts the whole source transaction into quarantine and does not apply it. This cannot be "
            "taken back: the accounts that it touches stay degraded, and I5 and S2 do not check them any "
            "more.",
        ]
    if "C5" in failed:
        steps.append(
            "Find out who changed the source schema. Put it back, or change the contract and the silver "
            "tables on purpose."
        )
    if failed.get("C4") in (CanResolve.NO.value, CanResolve.IN_PART.value):
        steps.append(
            "Find out who made the change that cannot be cleared; it takes a superuser. No command helps: "
            "from there on, silver cannot follow the source."
        )
    # The pipeline is at fault, not the data.
    if failed.get("I8") or CanResolve.NO.value in (failed.get("S1"), failed.get("S2")):
        steps.append(
            "Look for the fault in the pipeline. The logs of Debezium and of the bronze writer:\n\n"
            + _code(PIPELINE_LOGS)
            + "\n\nThe replication slot, which must be the one that `dev up` made. If it was moved or made "
            "again, changes were skipped:\n\n" + _code(SLOT)
        )
    again = "Run again. Until the cause is gone, every run is blocked in the same way:"
    steps.append(f"{again}\n\n{_code(RUN_AGAIN)}")
    return "\n".join(f"{number}. {_indented(step)}" for number, step in enumerate(steps, start=1))


def _names(checks: Sequence[dict[str, Any]]) -> str:
    return ", ".join(check["check"] for check in checks)


def _code(text: str) -> str:
    return f"```text\n{text}\n```"


def _indented(text: str) -> str:
    """As the content of a list item, blank lines and code blocks included."""
    first, *rest = text.splitlines()
    return "\n".join([first, *(f"   {line}" if line else "" for line in rest)])


def _capped(items: Sequence[str]) -> list[str]:
    left_out = len(items) - MAX_ROWS
    return [*items[:MAX_ROWS], *([f"({left_out} more in the JSON file)"] if left_out > 0 else [])]


def _table(columns: Sequence[str], rows: Sequence[Sequence[Any]]) -> str:
    lines = [columns, ["---"] * len(columns), *([_cell(value) for value in row] for row in rows[:MAX_ROWS])]
    text = "\n".join(f"| {' | '.join(line)} |" for line in lines)
    if len(rows) > MAX_ROWS:
        text += f"\n\n{len(rows) - MAX_ROWS} more rows are in the JSON file."
    return text


def _cell(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, list):
        return ", ".join(_cell(item) for item in value)
    # A line break or a bar in the data would break the table, and a tag or a link would be drawn as
    # one. The data is to be read as it is.
    text = html.escape(" ".join(str(value).split()), quote=False)
    return re.sub(r"([\\|`\[\]])", r"\\\1", text)
