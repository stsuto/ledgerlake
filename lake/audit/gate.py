"""The audit gate: run every check against the snapshots a run wants to publish.

Each check is one SQL file in `checks/` that returns the rows breaking its rule, so an empty
result means the check passed. The gate reads through PyIceberg, by snapshot id, and hands the
rows to an in-memory DuckDB; it does not use DuckDB's Iceberg extension (SPEC.md).

I1 and I8 look at silver alone. S1 and S2 compare it with the numbers of the run's checkpoint. C5
is not here: it runs in Postgres, in the checkpoint's transaction (`source_schema.py`). The other
checks arrive in milestone 3b.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
from pyiceberg.catalog import Catalog

from lake.applier.checkpoint import Checkpoint
from lake.duckdb_extensions import connect_duckdb
from lake.tables import LakeNames

CHECKS_DIR = Path(__file__).resolve().parent / "checks"
CHECKS = ("I1", "I8", "S1", "S2")


@dataclass(frozen=True)
class CheckResult:
    check: str
    # The rows that break the rule, as the check's SQL returns them.
    offending: list[dict[str, Any]]

    @property
    def passed(self) -> bool:
        return not self.offending


def audit(
    catalog: Catalog, names: LakeNames, targets: Mapping[str, int], checkpoint: Checkpoint
) -> list[CheckResult]:
    """Check the snapshots in `targets`, which maps each silver table to a snapshot id."""
    return run_checks(
        {
            # The checks name the tables as the source does: accounts, journal_entries, ...
            name.split(".")[1]: catalog.load_table(name).scan(snapshot_id=targets[name]).to_arrow()
            for name in names.silver
        },
        checkpoint,
    )


def run_checks(tables: Mapping[str, pa.Table], checkpoint: Checkpoint) -> list[CheckResult]:
    results = []
    with connect_duckdb() as conn:
        for name, table in {**tables, **checkpoint_tables(checkpoint)}.items():
            conn.register(name, table)
        for check in CHECKS:
            cursor = conn.execute((CHECKS_DIR / f"{check}.sql").read_text(encoding="utf-8"))
            columns = [column[0] for column in cursor.description or []]
            offending = [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]
            results.append(CheckResult(check, offending))
    return results


def checkpoint_tables(checkpoint: Checkpoint) -> dict[str, pa.Table]:
    """The checkpoint's numbers as two small tables, for S1 and S2."""
    totals = {"lines": checkpoint.line_count}
    for currency, (debits, credits_) in checkpoint.totals.items():
        totals[f"{currency} debits"] = debits
        totals[f"{currency} credits"] = credits_
    return {
        "checkpoint_totals": pa.table(
            # Arrow has no 128-bit integer. A decimal without decimal places holds a total that has
            # outgrown 64 bits, and holds it exactly.
            {
                "total": pa.array(totals.keys(), pa.string()),
                "amount": pa.array(totals.values(), pa.decimal128(38, 0)),
            }
        ),
        "checkpoint_balances": pa.table(
            {
                "account_id": pa.array(checkpoint.balances.keys(), pa.int64()),
                "balance_minor": pa.array(checkpoint.balances.values(), pa.int64()),
            }
        ),
    }
