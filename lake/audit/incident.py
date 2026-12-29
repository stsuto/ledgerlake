"""The incident report of a blocked run: what failed, where to look, and what to do about it."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

from lake.applier.assembly import SourceTransaction
from lake.applier.quarantine import Rejected
from lake.audit.gate import CheckResult
from lake.settings import REPO_ROOT
from lake.tables import LakeNames

INCIDENTS_DIR = REPO_ROOT / "reports" / "incidents"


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
    transactions: Sequence[SourceTransaction] = ()  # what the run applied, or tried to
    quarantined: Sequence[Rejected] = ()  # by this run
    # The runs whose rows in quarantine.rejected_events count: the complete ones, and this one.
    quarantine_runs: Sequence[str] = ()
    degraded_accounts: Sequence[int] = ()
    # The snapshot of each silver table's branch. Empty if the run was blocked before it wrote.
    targets: Mapping[str, int] = field(default_factory=dict)


def write_report(incident: Incident, directory: Path | None = None) -> Path:
    """Write <run id>.md and <run id>.json, and return the path of the first."""
    raise NotImplementedError
