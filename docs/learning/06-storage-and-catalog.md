# 06: Iceberg, the object store and the catalog

## In short

The lake tables are Apache Iceberg tables: data files in an object store, plus metadata that says which files belong to which version. A catalog holds the pointer to the current metadata, and moving that pointer is what makes a commit atomic.

## What it does

| Part | Role here |
| --- | --- |
| Silo | Stores the files. It is a maintained fork of MinIO and speaks Amazon's S3 protocol |
| Iceberg | The table format: how files and metadata form a table |
| Lakekeeper | The catalog. It knows each table's current metadata and accepts or refuses commits |
| PyIceberg | The Python library that does every write |

The tables, from [tables.py](../../lake/tables.py):

- `bronze.cdc_events`: every raw event;
- `silver.accounts`, `silver.journal_entries`, `silver.journal_lines`: the published, typed tables;
- `ops.audit_runs`: what each run did;
- `ops.resolutions`: what a person decided;
- `quarantine.rejected_events`: what runs did not apply.

## How it works

**A snapshot** is one version of a table: a list of the data files that belong to it. Files are never changed. A commit writes new files and a new snapshot, which names its parent. Old snapshots stay readable by id, which is **time travel**.

**A branch** is a named pointer to a snapshot. `main` is the one that readers get. A run writes to a branch called `audit_<run id>`, so its rows exist and nobody sees them ([09](09-run-and-publish.md)).

**An atomic commit.** A writer prepares everything and then asks the catalog to swap the metadata. The request carries requirements, such as "`main` still points at snapshot X". The catalog checks them and swaps, or refuses. Atomic means that a reader sees all of a commit or nothing of it. Iceberg makes one table atomic, not three together.

**Setup.** `init` in [setup.py](../../lake/setup.py) creates the bucket, registers it in Lakekeeper as a **warehouse**, and creates the tables. `create_tables` sets `commit.retry.num-retries=0` on all of them. `_first_snapshot` commits an empty snapshot to each silver table, because a branch needs a snapshot to start from.

**Field ids.** Iceberg identifies a column by a number and not by its name. The schemas write the numbers out: a renumbered column would be a different column.

**Keys are not enforced.** The silver schemas name `id` as identifier field. PyIceberg's `upsert` uses it to match rows. Iceberg does not refuse a second row with the same id, which is why check I8 exists.

**Access to files.** A client asks the catalog for a table and gets short-lived storage credentials with it. Only `init`, which sets the catalog up, has to be given the store's password.

**One address.** Lakekeeper gives the same S3 address to every client, so it must work on the host and between containers. It is `http://silo.localhost:<port>`. Inside the compose network that name is an alias of the Silo container. On the host, `*.localhost` is the machine itself. The S3 client inside PyArrow always takes such a name as the machine itself, also in a container. The bronze writer therefore shares Silo's network, where that is true ([ADR-0005](../adr/0005-the-stack-and-dev-up.md)).

## Why it is built this way

- **Iceberg and not plain Parquet files.** Atomic commits, branches, snapshot properties and time travel all come from the table format. The design uses each of them.
- **Iceberg's own branches and not Nessie or lakeFS.** Those would version all tables at once, which is stronger. They are also one more system, and branches are enough with a publishing record.
- **PyIceberg for all writes.** One writer library means one place to understand conflicts. DuckDB can write to Iceberg too, and is kept from it ([12](12-duckdb-and-queries.md)).
- **Our own publish step.** PyIceberg 0.12.0 has no call that moves `main` forward safely. Its `set_current_snapshot` accepts any snapshot of the table, so our code checks ancestry first ([ADR-0001](../adr/0001-spike-pinned-versions-and-answers.md), question 5).

## What breaks without it

| Without | What happens | Test |
| --- | --- | --- |
| The catalog's requirement on `main` | A commit based on old metadata overwrites a newer one | `test_the_catalog_rejects_a_commit_when_main_moved_after_the_load` |
| Commit retries switched off | A stale writer's rows are added a second time | `test_of_two_writers_on_the_same_offsets_the_late_one_fails` |
| The ancestor check | A stale run replaces published rows | `test_a_stale_run_cannot_replace_what_another_run_published` |
| Check I8 | A row that was applied twice stays | `test_a_row_that_silver_already_has_blocks_the_run_on_i8` |

## Questions an interviewer may ask

1. **What does the catalog do that the object store cannot?** It decides which of two commits wins. It compares the expected state with the real one and swaps the pointer in one step.
2. **What is the difference between a branch and a copy?** A branch is a pointer. Creating it copies no data, and the branch shares every file with `main` until something is written to it.
3. **What happens to the data of a blocked run?** Its files and snapshots stay. The next run drops the branch, which removes only the name. The snapshot can still be read by id.
4. **Do old snapshots ever go away?** Not in the MVP. Nothing expires them, and nothing compacts small files. Both are planned for milestone 5.
5. **Why is there an empty snapshot in a new silver table?** Without one there is nothing to branch from. PyIceberg would start a snapshot without a parent, and `main` could not be its ancestor.
6. **Can one commit cover three tables?** Lakekeeper has an endpoint for that, but PyIceberg has no client for it. That is why publishing is three commits.

## Look for yourself

Which three snapshots belong together, for each published run:

```powershell
uv run ledgerlake query "SELECT seq, accounts_snapshot_id, entries_snapshot_id, lines_snapshot_id FROM ops.audit_runs WHERE state = 'complete' ORDER BY seq"
```

The experiments behind this note are in `git show 0076675:spike/README.md`. Their output is in [ADR-0001](../adr/0001-spike-pinned-versions-and-answers.md).
