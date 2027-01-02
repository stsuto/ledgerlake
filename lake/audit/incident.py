"""The incident report of a blocked run: what failed, where to look, and what to do about it.

`<run id>.json` holds everything, for a program. `<run id>.md` says the same to a person and is made
from the same data (`incident_text.py`). What a failure means is in `findings.py`, and the queries
that reproduce it are in `reproduce.py`.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from lake.applier.assembly import SourceTransaction
from lake.applier.quarantine import Rejected
from lake.audit.findings import CanResolve, Finding, explain
from lake.audit.gate import CheckResult
from lake.audit.incident_text import markdown
from lake.audit.reproduce import (
    belongs_to,
    check_inputs,
    check_query,
    lake_command,
    schema_query,
    source_command,
)
from lake.audit.source_schema import CHECK as SCHEMA_CHECK
from lake.settings import REPO_ROOT
from lake.tables import LakeNames

INCIDENTS_DIR = REPO_ROOT / "reports" / "incidents"

# What each check that can block a run asks for. C1 to C3 are not here: they never block one.
RULES = {
    "C4": "Rows are only inserted, and an account update changes only its three counters.",
    "C5": "The source schema matches the contract, or differs only by new nullable columns.",
    "I1": "Each entry's debits equal its credits, and every line is on an account in the entry's currency.",
    "I2": "Every entry has at least two lines.",
    "I3": "No two entries have the same business_key.",
    "I4": "An entry is reversed at most once.",
    "I5": "No merchant account has an available balance below zero.",
    "I6": "Across the whole ledger, debits equal credits in each currency.",
    "I7": "In each source transaction, an account's balance changes by exactly what its lines add up to.",
    "I8": "No primary key is in a silver table twice.",
    "S1": "Silver has the line count and the debit and credit totals of the source at the checkpoint.",
    "S2": "Each account has the balance it has in the source at the checkpoint, by its lines and as cached.",
}


@dataclass(frozen=True)
class Incident:
    """All that a blocked run knows when it is blocked by a failed check."""

    run_id: str
    names: LakeNames
    reason: str
    checks: Sequence[CheckResult]  # every check that ran, passed ones included
    cursor: int  # where the run started: the last applied source transaction
    # None if C5 failed: there is no checkpoint then, and bronze was not read.
    checkpoint_id: str | None = None
    checkpoint_lsn: int | None = None  # of its END marker, the last one the run read
    # What the run applied, or tried to. If C4 failed: every transaction that C4 looked at.
    transactions: Sequence[SourceTransaction] = ()
    quarantined: Sequence[Rejected] = ()  # by this run
    degraded_accounts: Sequence[int] = ()
    # If C4 failed: the entries that the run saw changed or deleted and that still have lines in the
    # source, with their currency there (`checkpoint.entries_with_lines`).
    still_in_source: Mapping[str, str | None] = field(default_factory=dict)
    # The snapshot of each silver table's branch. Empty if the run was blocked before it wrote.
    targets: Mapping[str, int] = field(default_factory=dict)
    # Those of `targets` that have no row (`reproduce.tables_without_rows`).
    empty_tables: Collection[str] = ()


def write_report(incident: Incident, directory: Path | None = None) -> Path:
    """Write <run id>.md and <run id>.json, and return the path of the first."""
    # Looked up now and not as a default value, so that a test can put another folder in its place.
    folder = INCIDENTS_DIR if directory is None else directory
    folder.mkdir(parents=True, exist_ok=True)
    content = report(incident)
    # The Markdown file last: it points to the other one.
    text = json.dumps(content, indent=2, ensure_ascii=False, default=str)
    _write(folder / f"{incident.run_id}.json", text + "\n")
    path = folder / f"{incident.run_id}.md"
    _write(path, markdown(content))
    return path


def _write(path: Path, text: str) -> None:
    path.write_text(text, encoding="utf-8", newline="\n")


def report(incident: Incident) -> dict[str, Any]:
    """The content of the JSON file."""
    findings = explain(incident.checks, incident.transactions, incident.still_in_source)
    return {
        "run_id": incident.run_id,
        "reason": incident.reason,
        "checkpoint_id": incident.checkpoint_id,
        "started_after_lsn": incident.cursor,
        "read_up_to_lsn": incident.checkpoint_lsn,
        "failed_checks": [_failed_check(incident, finding) for finding in findings],
        "passed_checks": [check.check for check in incident.checks if check.passed],
        "source_transactions_to_look_at": _to_look_at(incident, findings),
        # The same name on each silver table (`lake/applier/branches.py`).
        "branch": f"audit_{incident.run_id}" if incident.targets else None,
        "snapshots": dict(incident.targets),
        "quarantined": [
            {
                "source_tx_id": rejected.transaction.source_tx_id,
                "rejected_by": rejected.rejected_by,
                "reason": rejected.reason,
            }
            for rejected in incident.quarantined
        ],
        "degraded_accounts": list(incident.degraded_accounts),
    }


def _to_look_at(incident: Incident, findings: Sequence[Finding]) -> list[dict[str, Any]]:
    """Every source transaction that can be resolved. First the ones that most failed checks lead to:
    one wrong transaction usually fails several checks, and some of them name sound ones as well."""
    found = []
    for transaction in incident.transactions:
        tx = transaction.source_tx_id
        if checks := [finding.check for finding in findings if tx in finding.to_resolve]:
            query = transaction_query(incident.names, tx, transaction.end_lsn)
            found.append(
                {
                    "source_tx_id": tx,
                    "checks": checks,
                    "show": lake_command(query),
                    "resolve": resolve_command(tx),
                }
            )
    # Those with equally many checks stay in commit order.
    return sorted(found, key=lambda one: -len(one["checks"]))


def _failed_check(incident: Incident, finding: Finding) -> dict[str, Any]:
    query, command = _reproduce(incident, finding.check)
    return {
        "check": finding.check,
        "rule": RULES[finding.check],
        # The short answer for a program: once the commands below are run, will this check pass?
        "resolvable": finding.can_resolve in (CanResolve.YES, CanResolve.WITH_ANOTHER_CHECK),
        "can_resolve": finding.can_resolve.value,
        "why": finding.why,
        "source_transactions": [
            tx.source_tx_id
            for tx in incident.transactions
            if any(tx.source_tx_id in sources for sources in finding.sources)
        ],
        "resolve_commands": [resolve_command(tx) for tx in finding.to_resolve],
        "offending": [
            {"row": row, "source_transactions": sources}
            for row, sources in zip(finding.offending, finding.sources, strict=True)
        ],
        "query": query,
        "command": command,
    }


def resolve_command(source_tx_id: int) -> str:
    return f'uv run ledgerlake resolve --source-tx {source_tx_id} --reason "..."'


def _reproduce(incident: Incident, check: str) -> tuple[str, str]:
    """The query, and the command that runs it."""
    if check == SCHEMA_CHECK:
        query = schema_query()
        return query, source_command(query)
    # Every other check runs after the checkpoint has arrived.
    assert incident.checkpoint_id is not None
    assert incident.checkpoint_lsn is not None
    inputs = check_inputs(
        incident.names,
        targets=incident.targets,
        empty_tables=incident.empty_tables,
        cursor=incident.cursor,
        checkpoint_id=incident.checkpoint_id,
        checkpoint_lsn=incident.checkpoint_lsn,
        not_applied=[rejected.transaction.source_tx_id for rejected in incident.quarantined],
        run_id=incident.run_id,
    )
    query = check_query(check, inputs)
    return query, lake_command(query)


def transaction_query(names: LakeNames, source_tx_id: int, end_lsn: int) -> str:
    """What the source transaction with its END marker at `end_lsn` did, one row per change. `ledgerlake
    resolve` shows it too."""
    # Single fields, not the row images: DuckDB cuts long text off when it prints a table, and the
    # amounts are what a person has to see before a `resolve` that cannot be taken back.
    return (
        "SELECT source_table, op, coalesce(after, before) ->> 'id' AS id, "
        "coalesce(after, before) ->> 'account_id' AS account, coalesce(after, before) ->> 'side' AS side, "
        "before ->> 'amount_minor' AS old_amount, after ->> 'amount_minor' AS amount, "
        "before ->> 'balance_minor' AS old_balance, after ->> 'balance_minor' AS balance "
        # Distinct: bronze holds a change twice if it was delivered twice, and an entry would then
        # seem to have twice its lines.
        "FROM (SELECT DISTINCT source_table, op, lsn, before, after "
        f"FROM {names.bronze_events} AS change "
        f"WHERE {belongs_to(names, str(source_tx_id), str(end_lsn))}) ORDER BY lsn"
    )
