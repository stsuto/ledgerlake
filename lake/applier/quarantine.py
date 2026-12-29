"""Quarantine: source transactions that are in the source and that silver does not take."""

from __future__ import annotations

from dataclasses import dataclass

from lake.applier.assembly import SourceTransaction

# `rejected_by` of a source transaction that a person cleared with `ledgerlake resolve`. The others
# are named after the check that rejected them: C1, C2 or C3.
RESOLVED = "resolve"


@dataclass(frozen=True)
class Rejected:
    """One source transaction that a run does not apply. Always the whole transaction."""

    transaction: SourceTransaction
    rejected_by: str
    reason: str
