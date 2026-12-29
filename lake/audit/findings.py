"""What a failed check means for the person who reads the report: which source transactions of the
run the offending rows come from, and whether `ledgerlake resolve` can clear the check.

The rules are the table in SPEC.md, "Blocked runs and quarantine". One idea is behind all of them:
`resolve` keeps a source transaction of this run out of silver, and S1 and S2 then have to explain
the difference. So it can clear what such a transaction brought, and nothing else.
"""

from __future__ import annotations

import enum
from collections import defaultdict
from collections.abc import Iterable, Mapping, Sequence, Set
from dataclasses import dataclass
from typing import Any

from lake.applier.assembly import SourceTransaction
from lake.audit.gate import CheckResult

Row = dict[str, Any]

# The two checks that compare silver as a whole with the source.
SOURCE_CHECKS = ("S1", "S2")


class CanResolve(enum.Enum):
    YES = "yes"
    IN_PART = "in part"  # some of the offending rows; the check fails again on the others
    WITH_ANOTHER_CHECK = "only with another check"
    NO = "no"


@dataclass(frozen=True)
class Finding:
    check: str
    offending: list[Row]
    # For each offending row, the source transactions of this run that it comes from, in commit
    # order. Empty if there is none.
    sources: list[list[int]]
    can_resolve: CanResolve
    why: str
    to_resolve: list[int]  # the source transactions that `resolve` can take out, in commit order


EARLIER_RUN = (
    "A row without a source transaction was published by an earlier run. `resolve` only keeps source "
    "transactions of this run out of silver."
)
APPLIED_TWICE = (
    "The source enforces its primary keys, so it does not hold a key twice. The pipeline applied a row "
    "twice: the fault is in the run and not in the data."
)
APPLIED_TWICE_TOO = (
    "I8 fails too: the pipeline applied a row twice, and a row that is there twice can make this check "
    "fail as well. Nothing can be cleared before that fault is found."
)
SCHEMA = (
    "The schema is not part of any source transaction, and nothing was read. Put the source schema back, "
    "or change the contract (`SOURCE_CONTRACT` in lake/audit/source_schema.py)."
)


def explain(
    checks: Sequence[CheckResult],
    transactions: Sequence[SourceTransaction],
    published_lines: Mapping[str, Set[int]],
) -> list[Finding]:
    """One finding for each failed check, in the order of `checks`. `published_lines` has the line
    ids, in published silver, of every entry that `transactions` delete."""
    origins = Origins(transactions)
    failed = [check for check in checks if not check.passed]
    unbalanced = next((check.offending for check in failed if check.check == "I1"), [])
    sources = {
        check.check: [
            origins.in_commit_order(_sources(check.check, row, unbalanced, origins))
            for row in check.offending
        ]
        for check in failed
    }
    if any(check.check == "I8" for check in failed):
        # An entry that was applied twice has its business key twice (I3), a reversal reverses twice
        # (I4). The source has them once, and to quarantine a sound transaction would hide the fault.
        return [
            _not_resolvable(
                check, sources[check.check], APPLIED_TWICE if check.check == "I8" else APPLIED_TWICE_TOO
            )
            for check in failed
        ]
    findings = {
        check.check: _finding(check, sources[check.check], transactions, published_lines, origins)
        for check in failed
        if check.check not in SOURCE_CHECKS
    }
    # S1 and S2 last: what is true of them depends on the others.
    others = list(findings.values())
    for check in failed:
        if check.check in SOURCE_CHECKS:
            findings[check.check] = _source_finding(check, sources[check.check], others)
    return [findings[check.check] for check in failed]


class Origins:
    """Which source transaction of the run wrote what. All lists are in commit order."""

    def __init__(self, transactions: Sequence[SourceTransaction]) -> None:
        self.position = {tx.source_tx_id: number for number, tx in enumerate(transactions)}
        self.of_row: dict[tuple[str, str], list[int]] = defaultdict(list)  # by table and primary key
        self.of_entry: dict[str, list[int]] = defaultdict(list)  # wrote the entry or a line of it
        self.of_account: dict[int, list[int]] = defaultdict(list)  # wrote a line on the account
        self.currency: dict[str, str] = {}  # of each entry that this run brought
        for transaction in transactions:
            for event in transaction.events:
                if event.after is not None:
                    self._add(event.source_table, event.after, event.source_tx_id)

    def _add(self, table: str, image: Row, source_tx_id: int) -> None:
        # With .get, because C4 looks at changes before the row contracts have judged them.
        self.of_row[table, str(image.get("id"))].append(source_tx_id)
        if table == "journal_entries":
            self.of_entry[str(image.get("id"))].append(source_tx_id)
            self.currency[str(image.get("id"))] = str(image.get("currency"))
        elif table == "journal_lines":
            self.of_entry[str(image.get("entry_id"))].append(source_tx_id)
            if isinstance(image.get("account_id"), int):
                self.of_account[image["account_id"]].append(source_tx_id)

    def in_commit_order(self, source_tx_ids: Iterable[int]) -> list[int]:
        """Each one once. An id that is not of this run is left out."""
        return sorted(set(source_tx_ids) & self.position.keys(), key=self.position.__getitem__)


def _sources(check: str, row: Row, unbalanced: list[Row], origins: Origins) -> list[int]:
    """The source transactions behind one offending row. The names are the columns that the check's
    SQL file returns."""
    match check:
        case "C4" | "I7":
            return [row["source_tx_id"]]
        case "I1" | "I2":
            return origins.of_entry[row["entry_id"]]
        case "I3":
            return [tx for entry_id in row["entry_ids"] for tx in origins.of_row["journal_entries", entry_id]]
        case "I4":
            reversals = row["reversing_entry_ids"]
            return [tx for entry_id in reversals for tx in origins.of_row["journal_entries", entry_id]]
        case "I5":
            return origins.of_account[row["account_id"]]
        case "I6":
            return [
                tx
                for entry in unbalanced
                if _is_behind(entry, row["currency"], origins)
                for tx in origins.of_entry[entry["entry_id"]]
            ]
        case "I8":
            return origins.of_row[row["silver_table"], row["id"]]
        case _:
            return []  # C5 is about the schema, S1 and S2 are about silver as a whole


def _is_behind(entry: Row, currency: str | None, origins: Origins) -> bool:
    """Whether this offending row of I1 can be a reason for I6 to fail in `currency`."""
    of_entry = origins.currency.get(entry["entry_id"])
    if of_entry is None:
        # Only lines of it are of this run, so its currency is not known here. Name it: leaving out
        # the one that is at fault would be worse.
        return True
    return of_entry == currency and entry["debits"] != entry["credits"]


def _finding(
    check: CheckResult,
    sources: list[list[int]],
    transactions: Sequence[SourceTransaction],
    published_lines: Mapping[str, Set[int]],
    origins: Origins,
) -> Finding:
    """A C or I check."""
    if check.check == "C5":
        return _not_resolvable(check, sources, SCHEMA)
    # A source transaction goes to quarantine as a whole or not at all. So one change that S1 could
    # not explain keeps the whole transaction from being cleared.
    unexplained = _unexplained_changes(transactions, published_lines) if check.check == "C4" else {}
    clearable = [[tx for tx in row if tx not in unexplained] for row in sources]
    to_resolve = origins.in_commit_order(tx for row in clearable for tx in row)
    if all(clearable):
        why = _what_to_choose(check, sources)
        return Finding(check.check, check.offending, sources, CanResolve.YES, why, to_resolve)

    reasons = [unexplained[tx] for row in sources for tx in row if tx in unexplained]
    why = " ".join(dict.fromkeys(reasons)) or EARLIER_RUN
    if not to_resolve:
        return _not_resolvable(check, sources, why)
    why = f"The check will fail again on {clearable.count([])} of its {len(clearable)} rows. {why}"
    return Finding(check.check, check.offending, sources, CanResolve.IN_PART, why, to_resolve)


def _unexplained_changes(
    transactions: Sequence[SourceTransaction], published_lines: Mapping[str, Set[int]]
) -> dict[int, str]:
    """The source transactions with a change that S1 cannot account for once it is in quarantine, and
    why. S1 takes the quarantined lines off the source's numbers, by their row images, and so sees
    only what happened to lines. Resolved, such a transaction would block every later run on S1."""
    found = {}
    left = _lines_left(transactions, published_lines)
    for transaction in transactions:
        for event in transaction.events:
            tx, before, after = event.source_tx_id, event.before or {}, event.after or {}
            if event.op == "t":
                found[tx] = (
                    f"Source transaction {tx} has a truncate, which has no row images: nothing says what "
                    "it removed."
                )
            elif event.source_table != "journal_entries":
                continue
            # An entry has lines. If none is known, nothing says that they are gone.
            elif event.op == "d" and left.get(str(before.get("id"))) != set():
                found[tx] = (
                    f"Source transaction {tx} deletes a journal entry, and not all of its lines. Those "
                    "that are left have no currency in the source any more, and S1 could not account for "
                    "that."
                )
            elif event.op == "u" and before.get("currency") != after.get("currency"):
                found[tx] = (
                    f"Source transaction {tx} changes the currency of a journal entry. Its lines then "
                    "count in another total in the source, and S1 could not account for that."
                )
    return found


def _lines_left(
    transactions: Sequence[SourceTransaction], published_lines: Mapping[str, Set[int]]
) -> dict[str, set[Any]]:
    """The lines that each entry still has in the source after all of `transactions`. That is the
    moment of the checkpoint, which S1 compares with."""
    left: dict[str, set[Any]] = defaultdict(set)
    for entry_id, line_ids in published_lines.items():
        left[entry_id] |= line_ids
    for transaction in transactions:
        for event in transaction.events:
            if event.source_table != "journal_lines":
                continue
            if event.before is not None:
                left[str(event.before.get("entry_id"))].discard(event.before.get("id"))
            if event.after is not None:
                left[str(event.after.get("entry_id"))].add(event.after.get("id"))
    return left


def _what_to_choose(check: CheckResult, sources: list[list[int]]) -> str:
    """Which of the named source transactions to resolve. Resolving more than necessary would take
    good entries out of silver, and nothing brings them back."""
    if check.check in ("I3", "I4"):
        if any(len(row) > 1 for row in sources):
            return (
                "One entry of each row may stay, and resolving the others is enough. Do not resolve all "
                "of them. An entry that an earlier run published stays in any case."
            )
        return "One source transaction is named for each row, and resolving it is enough."
    if check.check == "I5":
        return (
            "One source transaction is enough for each account: I5 and S2 skip an account that a "
            "resolved transaction touches. Take the one that is wrong, not all of them."
        )
    if any(len(row) > 1 for row in sources):
        return "The rows come from source transactions of this run. Resolve the one that is wrong."
    return "The rows come from source transactions of this run."


def _source_finding(check: CheckResult, sources: list[list[int]], others: list[Finding]) -> Finding:
    """S1 or S2. They judge the pipeline, unless another check has found that the data is wrong."""
    clearable = [finding.check for finding in others if finding.to_resolve]
    if clearable:
        names, verb = in_words(clearable), "is" if len(clearable) == 1 else "are"
        why = (
            f"There is nothing to resolve for {check.check} itself. It is expected to pass once {names} "
            f"{verb} cleared. If it still fails then, and no C or I check does, the fault is in the "
            "pipeline and not in the data."
        )
        return Finding(check.check, check.offending, sources, CanResolve.WITH_ANOTHER_CHECK, why, [])
    if others:
        names = in_words([finding.check for finding in others])
        why = f"It fails together with {names}, which `resolve` cannot clear either. Look there first."
        return _not_resolvable(check, sources, why)
    return _not_resolvable(
        check,
        sources,
        "No C or I check fails, so the data is sound, and silver still differs from the source. That is "
        "a fault in the pipeline: a change was lost or changed on its way.",
    )


def in_words(names: Sequence[str]) -> str:
    """I1, I6 and I7."""
    return " and ".join([", ".join(names[:-1]), names[-1]]) if len(names) > 1 else names[0]


def _not_resolvable(check: CheckResult, sources: list[list[int]], why: str) -> Finding:
    return Finding(check.check, check.offending, sources, CanResolve.NO, why, [])
