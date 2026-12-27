"""Step 4: write to a branch, publish it to main, and provoke publish conflicts.

Answers spike questions 1 (upsert with a branch), 5 (the publish step rejects a conflict),
6 (an empty append creates a first snapshot) and 7 (DuckDB reads a branch-only snapshot by id).
"""

from __future__ import annotations

import duckdb
import pyarrow as pa
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import CommitFailedException, NamespaceAlreadyExistsError, NoSuchTableError
from pyiceberg.schema import Schema
from pyiceberg.table import Table
from pyiceberg.table.snapshots import is_ancestor_of
from pyiceberg.types import LongType, NestedField, StringType

from common import WAREHOUSE, catalog, heading, lakekeeper_url

TABLE = "silver.spike_accounts"
SCHEMA = Schema(
    NestedField(1, "id", LongType(), required=True),
    NestedField(2, "code", StringType(), required=False),
    NestedField(3, "balance_minor", LongType(), required=False),
    identifier_field_ids=[1],  # the key that upsert matches on
)
ARROW = pa.schema([pa.field("id", pa.int64(), nullable=False), pa.field("code", pa.string()), pa.field("balance_minor", pa.int64())])


class NotAnAncestor(Exception):
    pass


def rows(*items: tuple[int, str, int]) -> pa.Table:
    return pa.Table.from_pylist([{"id": i, "code": c, "balance_minor": b} for i, c, b in items], schema=ARROW)


def main_id(table: Table) -> int:
    snapshot = table.snapshot_by_name("main")
    assert snapshot is not None
    return snapshot.snapshot_id


def branch_from_main(cat: Catalog, name: str) -> Table:
    table = cat.load_table(TABLE)
    table.manage_snapshots().create_branch(snapshot_id=main_id(table), branch_name=name).commit()
    return cat.load_table(TABLE)


def head_of(cat: Catalog, branch: str) -> int:
    snapshot = cat.load_table(TABLE).snapshot_by_name(branch)
    assert snapshot is not None
    return snapshot.snapshot_id


def publish(cat: Catalog, target_snapshot_id: int, loaded: Table | None = None) -> None:
    """The publish step of SPEC.md for one table.

    Load the table once; stop unless main is an ancestor of the target; move main to the target
    in one commit made from that same loaded metadata. The catalog rejects the commit if main
    moved after the load, because the commit carries "main is still snapshot X" as a requirement.
    """
    table = loaded if loaded is not None else cat.load_table(TABLE)
    current = main_id(table)
    if not is_ancestor_of(target_snapshot_id, current, table.metadata):
        raise NotAnAncestor(f"main ({current}) is not an ancestor of the target ({target_snapshot_id})")
    table.manage_snapshots().set_current_snapshot(snapshot_id=target_snapshot_id).commit()


def ids(cat: Catalog, snapshot_id: int | None = None) -> list[int]:
    table = cat.load_table(TABLE)
    scan = table.scan(snapshot_id=snapshot_id) if snapshot_id else table.scan()
    return sorted(scan.to_arrow()["id"].to_pylist())


def main() -> None:
    cat = catalog()
    failures: list[str] = []
    try:
        cat.create_namespace("silver")
    except NamespaceAlreadyExistsError:
        pass
    try:
        cat.drop_table(TABLE)
    except NoSuchTableError:
        pass

    heading("question 6: does an empty append create a first snapshot?")
    table = cat.create_table(TABLE, schema=SCHEMA, properties={"commit.retry.num-retries": "0"})
    print(f"new table: current snapshot = {table.current_snapshot()}")
    table.append(rows())
    table = cat.load_table(TABLE)
    snapshot = table.current_snapshot()
    print(f"after an append of 0 rows, reloaded from the catalog: current snapshot = {snapshot.snapshot_id if snapshot else None}")
    if snapshot is None:
        raise SystemExit("no snapshot: `init` needs the fallback")
    print(f"  operation={snapshot.summary.operation.value}, total-records={snapshot.summary.additional_properties.get('total-records')}")
    s0 = snapshot.snapshot_id

    heading("run 1: append to a branch, main untouched, then publish")
    table = branch_from_main(cat, "audit_run1")
    table.append(rows((1, "BANK_CASH", 0), (2, "FEE_REVENUE", 0)), branch="audit_run1")
    r1 = head_of(cat, "audit_run1")
    print(f"main      -> snapshot {main_id(cat.load_table(TABLE))} (still the empty one: {main_id(cat.load_table(TABLE)) == s0}), ids {ids(cat)}")
    print(f"audit_run1 -> snapshot {r1}, ids {ids(cat, r1)}")
    publish(cat, r1)
    print(f"published: main -> {main_id(cat.load_table(TABLE))}, ids {ids(cat)}")

    heading("question 1: upsert with a branch argument")
    table = branch_from_main(cat, "audit_run2")
    result = table.upsert(rows((2, "FEE_REVENUE", 500), (3, "SUSPENSE", 70)), branch="audit_run2")
    r2 = head_of(cat, "audit_run2")
    print(f"upsert(branch='audit_run2'): rows_updated={result.rows_updated}, rows_inserted={result.rows_inserted}")
    branch_rows = cat.load_table(TABLE).scan(snapshot_id=r2).to_arrow().sort_by("id").to_pylist()
    print(f"audit_run2: {branch_rows}")
    print(f"main:       {cat.load_table(TABLE).scan().to_arrow().sort_by('id').to_pylist()}")

    heading("question 7: DuckDB reads a snapshot that exists only on a branch")
    con = duckdb.connect()
    con.execute("INSTALL iceberg")
    con.execute("LOAD iceberg")
    con.execute(f"ATTACH '{WAREHOUSE}' AS lake (TYPE iceberg, URI '{lakekeeper_url()}/catalog', AUTHORIZATION_TYPE 'none')")
    print("main, through the catalog:")
    print(con.sql("SELECT * FROM lake.silver.spike_accounts ORDER BY id"))
    try:
        print(f"AT (VERSION => {r2}), the head of audit_run2:")
        print(con.sql(f"SELECT * FROM lake.silver.spike_accounts AT (VERSION => {r2}) ORDER BY id"))
    except duckdb.Error as error:
        print(f"DuckDB could not read the branch snapshot: {type(error).__name__}: {error}")
        failures.append("DuckDB could not read the branch-only snapshot")
    print("the fallback: a PyIceberg scan by snapshot id, handed to DuckDB as an Arrow table:")
    branch_arrow = cat.load_table(TABLE).scan(snapshot_id=r2).to_arrow()
    print(duckdb.sql("SELECT count(*) AS rows, sum(balance_minor) AS total FROM branch_arrow"))
    publish(cat, r2)
    print(f"published run 2: main ids {ids(cat)}")

    heading("question 5, part 1: two runs branch from the same main; the second publish is stale")
    branch_from_main(cat, "audit_a").append(rows((10, "A", 1)), branch="audit_a")
    branch_from_main(cat, "audit_b").append(rows((20, "B", 1)), branch="audit_b")
    a, b = head_of(cat, "audit_a"), head_of(cat, "audit_b")
    publish(cat, a)
    print(f"run A published: main ids {ids(cat)}")
    try:
        publish(cat, b)
        print("run B published: THE CONFLICT WAS NOT REJECTED")
        failures.append("the stale run B was published")
    except NotAnAncestor as error:
        print(f"run B rejected by the ancestor check: {error}")
    print(f"main ids after the rejection: {ids(cat)}")

    heading("question 5, part 2: main moves between the load and the commit")
    branch_from_main(cat, "audit_c").append(rows((30, "C", 1)), branch="audit_c")
    branch_from_main(cat, "audit_d").append(rows((40, "D", 1)), branch="audit_d")
    c, d = head_of(cat, "audit_c"), head_of(cat, "audit_d")
    stale = cat.load_table(TABLE)  # run D loads the table: main is an ancestor of its target
    publish(cat, c)  # another run publishes in between
    try:
        publish(cat, d, loaded=stale)
        print("run D published from stale metadata: THE CONFLICT WAS NOT REJECTED")
        failures.append("run D was published from stale metadata")
    except CommitFailedException as error:
        print(f"run D rejected by the catalog: CommitFailedException: {str(error)[:300]}")
    print(f"main ids after the rejection: {ids(cat)}")

    heading("why the ancestor check is ours: set_current_snapshot alone accepts a stale branch")
    before = ids(cat)
    cat.load_table(TABLE).manage_snapshots().set_current_snapshot(snapshot_id=b).commit()
    after = ids(cat)
    print(f"main ids before: {before}")
    print(f"main ids after set_current_snapshot(run B's snapshot) with no check: {after}")
    print(f"rows that silently disappeared from main: {sorted(set(before) - set(after))}")

    heading("why a run only writes to a branch it just created")
    table = cat.load_table(TABLE)
    table.append(rows((99, "ORPHAN", 1)), branch="audit_never_created")
    orphan = cat.load_table(TABLE).snapshot_by_name("audit_never_created")
    assert orphan is not None
    print(f"append to a branch that does not exist: new snapshot {orphan.snapshot_id}, parent = {orphan.parent_snapshot_id}, ids {ids(cat, orphan.snapshot_id)}")

    heading("why bronze has no commit retries: two writers with the same stale table state")
    for retries in ("0", None):
        name = f"silver.spike_retries_{retries or 'default'}"
        try:
            cat.drop_table(name)
        except NoSuchTableError:
            pass
        cat.create_table(name, schema=SCHEMA, properties={"commit.retry.num-retries": retries} if retries else {})
        first, second = cat.load_table(name), cat.load_table(name)  # both writers load the same state
        first.append(rows((0, "offset", 0), (1, "offset", 1)))
        try:
            second.append(rows((0, "offset", 0), (1, "offset", 1)))  # the same two "offsets" again
            outcome = "second writer ACCEPTED"
        except CommitFailedException as error:
            outcome = f"second writer rejected ({str(error)[:60]}...)"
        result_ids = sorted(cat.load_table(name).scan().to_arrow()["id"].to_pylist())
        print(f"commit.retry.num-retries = {retries or 'default (4)'}: {outcome}; ids in the table: {result_ids}")
        if retries == "0" and result_ids != [0, 1]:
            failures.append("with no retries, the second writer still appended")

    heading("branches at the end")
    table = cat.load_table(TABLE)
    for name, ref in sorted(table.metadata.refs.items()):
        print(f"  {name}: {ref.snapshot_ref_type} -> {ref.snapshot_id}")
    table.manage_snapshots().remove_branch("audit_run1").commit()
    print(f"after remove_branch('audit_run1'): {sorted(cat.load_table(TABLE).metadata.refs)}; snapshot {r1} still in metadata: "
          f"{cat.load_table(TABLE).snapshot_by_id(r1) is not None}")
    if failures:
        raise SystemExit("FAILED: " + "; ".join(failures))


if __name__ == "__main__":
    main()
