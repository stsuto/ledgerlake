"""The query that reproduces a failed check: one statement to paste into a shell.

The gate hands a check its inputs from memory. A person has the lake. So the statement is the check's
own SQL file with the inputs in front of it, each read from the lake as it was at the time of the run:

    WITH accounts AS (SELECT * FROM silver.accounts AT (VERSION => 42)), ...
    SELECT * FROM (<the check>)

It stands between double quotes on a command line, in PowerShell and in bash. So nothing here may use
a double quote, a dollar sign or a backtick, and the comments of the SQL files are left out.
"""

from __future__ import annotations

import re
from collections.abc import Collection, Mapping, Sequence
from pathlib import Path

from pyiceberg.catalog import Catalog
from pyiceberg.schema import Schema

from lake.applier.run_records import COMPLETE
from lake.audit.gate import CHECKS_DIR, VIEWS, VIEWS_DIR
from lake.audit.source_schema import CHECK_FILE, SOURCE_CONTRACT
from lake.bronze.envelope import MARKER_TABLE
from lake.tables import SILVER_ACCOUNTS, SILVER_ENTRIES, SILVER_LINES, LakeNames
from source.connection import RUN

DUCKDB_TYPES = {
    "long": "BIGINT",
    "int": "INTEGER",
    "string": "VARCHAR",
    "boolean": "BOOLEAN",
    "timestamptz": "TIMESTAMPTZ",
}


def lake_command(query: str) -> str:
    return f'uv run python -m lake.query "{query}"'


def source_command(query: str) -> str:
    # As the role of the run. C5 looks at information_schema, which shows a role only what it may read.
    return f'docker compose exec -T source-db psql -U {RUN} -d ledger -c "{query}"'


def check_query(check: str, inputs: Mapping[str, str]) -> str:
    """The query for a check that runs in DuckDB."""
    return with_inputs(_read(CHECKS_DIR / f"{check}.sql"), inputs)


def schema_query() -> str:
    """The query for C5, which runs in Postgres. Its parameter, the contract, is written out."""
    tables = ",\n".join(
        f"'{table}', jsonb_build_object("
        + ", ".join(f"'{column}', '{definition}'" for column, definition in columns.items())
        + ")"
        for table, columns in SOURCE_CONTRACT.items()
    )
    return _read(CHECK_FILE).replace("%(contract)s", f"jsonb_build_object(\n{tables})")


def with_inputs(sql: str, inputs: Mapping[str, str]) -> str:
    """`sql` with the inputs it reads in front of it, and the inputs that those read."""
    needed: dict[str, str] = {}
    # Backwards: an input reads only inputs that stand before it in `inputs`.
    for name in reversed(list(inputs)):
        if any(_mentions(text, name) for text in (sql, *needed.values())):
            needed[name] = inputs[name]
    if not needed:
        return sql
    ctes = ",\n".join(f"{name} AS ({needed[name]})" for name in inputs if name in needed)
    return f"WITH {ctes}\nSELECT * FROM (\n{sql}\n)"


def check_inputs(
    names: LakeNames,
    *,
    targets: Mapping[str, int],
    empty_tables: Collection[str],
    cursor: int,
    checkpoint_id: str,
    checkpoint_lsn: int,
    not_applied: Sequence[int],
    run_id: str,
) -> dict[str, str]:
    """A SELECT for every name that a check can read (`gate.py` has the list). An input comes after
    the inputs that it reads itself."""
    return {
        **_silver(names, targets, empty_tables),
        "events": _events(names, cursor, checkpoint_lsn, not_applied),
        "quarantined_events": _quarantined_events(names, run_id, cursor),
        # The captured row of the checkpoint. The run itself used the numbers that it had read in
        # Postgres. If this query finds other rows than the run did, the captured row is wrong.
        "captured_checkpoint": f"""SELECT DISTINCT after FROM {names.bronze_events}
WHERE source_table = 'source_checkpoints' AND (after ->> 'id') = '{checkpoint_id}'""",
        "checkpoint_totals": CHECKPOINT_TOTALS,
        "checkpoint_balances": CHECKPOINT_BALANCES,
        **{view: _read(VIEWS_DIR / f"{view}.sql") for view in VIEWS},
    }


# The same two tables as `checkpoint_tables` in gate.py, from the JSON of the captured row.
CHECKPOINT_TOTALS = """SELECT 'lines' AS total, CAST(after ->> 'line_count' AS DECIMAL(38, 0)) AS amount
FROM captured_checkpoint
UNION ALL
SELECT key || ' debits', CAST(value ->> 'debits' AS DECIMAL(38, 0))
FROM captured_checkpoint, json_each(after ->> 'totals')
UNION ALL
SELECT key || ' credits', CAST(value ->> 'credits' AS DECIMAL(38, 0))
FROM captured_checkpoint, json_each(after ->> 'totals')"""
CHECKPOINT_BALANCES = """SELECT CAST(key AS BIGINT) AS account_id, CAST(value AS BIGINT) AS balance_minor
FROM captured_checkpoint, json_each(after ->> 'balances')"""


def _silver(names: LakeNames, targets: Mapping[str, int], empty_tables: Collection[str]) -> dict[str, str]:
    """The snapshots under audit. None if C4 failed: the run was blocked before it wrote."""
    schemas = zip(names.silver, (SILVER_ACCOUNTS, SILVER_ENTRIES, SILVER_LINES), strict=True)
    return {
        table.split(".")[1]: _no_rows(schema)
        if table in empty_tables
        else f"SELECT * FROM {table} AT (VERSION => {targets[table]})"
        for table, schema in schemas
        if table in targets
    }


def belongs_to(names: LakeNames, source_tx_id: str, end_lsn: str) -> str:
    """The condition that the bronze row `change` is an event of this source transaction. The same rule as
    `end_of` in lake/applier/assembly.py: no END marker with its id lies between the two, because an
    older transaction can have had the same id."""
    return f"""change.source_table <> '{MARKER_TABLE}' AND change.source_tx_id = {source_tx_id}
AND change.lsn <= {end_lsn} AND NOT EXISTS (SELECT 1 FROM {names.bronze_events} AS older
WHERE older.source_table = '{MARKER_TABLE}' AND older.op = 'END' AND older.source_tx_id = {source_tx_id}
AND older.lsn >= change.lsn AND older.lsn < {end_lsn})"""


def _events(names: LakeNames, cursor: int, last_lsn: int, not_applied: Sequence[int]) -> str:
    """The changes that the run applied, or for C4 the ones that it looked at."""
    # Debezium can send an event twice, hence DISTINCT. The transactions are chosen by their END
    # markers and not by the LSN of an event, as in `bronze_reader.pending_rows`.
    select = f"""SELECT DISTINCT change.source_tx_id, change.source_table, change.op, change.lsn, change.key,
change.before, change.after
FROM {names.bronze_events} AS change, (
SELECT DISTINCT source_tx_id, lsn AS end_lsn FROM {names.bronze_events}
WHERE source_table = '{MARKER_TABLE}' AND op = 'END' AND lsn > {cursor} AND lsn <= {last_lsn}) AS pending
WHERE {belongs_to(names, "pending.source_tx_id", "pending.end_lsn")}"""
    if not_applied:
        select += f"\nAND change.source_tx_id NOT IN ({', '.join(map(str, not_applied))})"
    return select


def _quarantined_events(names: LakeNames, run_id: str, cursor: int) -> str:
    """What this run rejected, and what the runs before it did that completed."""
    # The run started at the cursor of the last complete run. A run that completes later has a higher
    # one, so this query keeps returning the same rows. It could also list the ids of the runs, but
    # there is one more with every run, and a command line has a limit.
    return f"""SELECT * FROM {names.rejected_events} WHERE run_id = '{run_id}' OR run_id IN (
SELECT run_id FROM {names.audit_runs} WHERE state = '{COMPLETE}' AND cursor_lsn <= {cursor})"""


def _no_rows(schema: Schema) -> str:
    """The columns of a table that has no rows, without reading it (`tables_without_rows`)."""
    columns = ", ".join(
        f"CAST(NULL AS {DUCKDB_TYPES[str(field.field_type)]}) AS {field.name}" for field in schema.fields
    )
    return f"SELECT {columns} WHERE false"


def tables_without_rows(catalog: Catalog, targets: Mapping[str, int]) -> list[str]:
    """The tables of `targets` whose snapshot has no row. DuckDB 2.0.1 cannot read the empty snapshot
    that `ledgerlake init` makes (`lake/query.py`), so the query must not try."""
    empty = []
    for name, snapshot_id in targets.items():
        snapshot = catalog.load_table(name).snapshot_by_id(snapshot_id)
        if snapshot is not None and snapshot.summary is not None and snapshot.summary["total-records"] == "0":
            empty.append(name)
    return empty


def _read(path: Path) -> str:
    """A SQL file without its comments."""
    lines = path.read_text(encoding="utf-8").splitlines()
    lines = [re.sub(r"--.*", "", line).rstrip() for line in lines]
    return "\n".join(line for line in lines if line)


def _mentions(sql: str, name: str) -> bool:
    # As a whole word: `events` is not in `quarantined_events`. A name too many only makes the
    # query longer.
    return re.search(rf"\b{name}\b", sql) is not None
