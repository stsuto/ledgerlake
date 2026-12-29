"""Scenario 5 of SPEC.md: a time-travel query on `silver.journal_lines` at the snapshot of an earlier
run. Expected: the balances as they were at that run."""

from __future__ import annotations

from lake.applier.run_records import records
from lake.catalog import connect_catalog
from lake.query import connect_lake
from lake.settings import StackSettings
from lake.tables import LakeNames
from tests.integration.pipeline import ledgerlake, source_rows
from tests.scenarios.faults import write_traffic


def balances_in_postgres(settings: StackSettings) -> dict[int, int]:
    return {row["id"]: row["balance_minor"] for row in source_rows(settings, "accounts")}


def balances_from_lines(settings: StackSettings, lines_snapshot_id: int) -> dict[int, int]:
    """Every account's balance, added up from the lines that the snapshot holds."""
    with connect_lake(settings.lake) as conn:
        rows = conn.execute(
            "SELECT a.id, CAST(coalesce(sum(CASE WHEN l.side = a.normal_side THEN l.amount_minor "
            "ELSE -l.amount_minor END), 0) AS BIGINT) FROM silver.accounts AS a "
            f"LEFT JOIN silver.journal_lines AS l AT (VERSION => {lines_snapshot_id}) "
            "ON l.account_id = a.id GROUP BY a.id"
        ).fetchall()
    return dict(rows)


def test_a_query_at_an_earlier_run_returns_the_balances_of_that_run(lake_stack: StackSettings) -> None:
    catalog = connect_catalog(lake_stack.lake)
    then: list[tuple[int, dict[int, int]]] = []
    for _ in range(3):
        write_traffic(lake_stack)
        # Nobody writes to the source between this line and the run's checkpoint.
        balances = balances_in_postgres(lake_stack)
        ledgerlake(lake_stack, "run")
        record = records(catalog, LakeNames())[-1]
        assert record["state"] == "complete"
        then.append((record["lines_snapshot_id"], balances))

    # Every run changed something, so a query that ignored the snapshot would be found out.
    assert then[0][1] != then[1][1] != then[2][1]
    for snapshot_id, balances in then:
        # An account that was opened later is in `silver.accounts` now, and had no line then.
        later = balances_from_lines(lake_stack, snapshot_id)
        assert {account: later[account] for account in balances} == balances
        assert {later[account] for account in later.keys() - balances.keys()} <= {0}

    # And as a person would ask, with the command.
    count = "SELECT count(*) AS lines FROM silver.journal_lines"
    first = ledgerlake(lake_stack, "query", f"{count} AT (VERSION => {then[0][0]})")
    assert first != ledgerlake(lake_stack, "query", count)
