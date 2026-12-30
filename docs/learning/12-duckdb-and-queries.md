# 12: DuckDB and queries

## In short

DuckDB is a SQL engine that runs inside the Python process, with no server. The project uses it in two separate ways: to run the checks of a run on data that PyIceberg has read, and to let a person query the published tables, read-only.

## What it does

| Use | Reads through | Needs DuckDB extensions |
| --- | --- | --- |
| The audit gate | PyIceberg, by snapshot id | No |
| `ledgerlake query`, and the commands in incident reports | The catalog, with DuckDB's `iceberg` extension | Yes |

## How it works

**The checks.** `audit` in [gate.py](../../lake/audit/gate.py) scans each branch snapshot with PyIceberg. The result is an **Arrow** table, a format for columns in memory that both libraries understand. `run_checks` registers the tables in an empty in-memory DuckDB under the names that the SQL files use, and runs each file.

**The queries.** `connect_lake` in [query.py](../../lake/query.py) loads the extensions and attaches the Lakekeeper catalog as a database. `silver.accounts` then means `main` of the published table. `print_query` prints the result, or DuckDB's message with exit code 1.

**Read-only.** The catalog is attached with `READ_ONLY`. DuckDB's extension can also insert, update and delete in Iceberg tables. Without the option, an `UPDATE` typed here would change `main` with no run and no audit. `query` also asks DuckDB's parser what it was given, and refuses everything but one `SELECT` (`require_only_reading`): a second statement could attach the catalog again, without the option. And that `SELECT` may call only the table functions in a short list. One that is not on it, `iceberg_rewrite_data_files`, commits to a table even when the attachment is read-only.

**Pinned extensions.** DuckDB downloads its extensions separately, and they have no version that can be asked for. A new build can appear under the same address. So the pin is a **checksum**, a fingerprint of the file:

- `install_and_verify` in [duckdb_extensions.py](../../lake/duckdb_extensions.py) installs `httpfs`, `avro` and `iceberg`, and compares each file with [extensions.sha256](../../infra/duckdb/extensions.sha256). `ledgerlake init` calls it first of all.
- `connect_duckdb` switches off automatic installing and loading for every connection of the project.
- The files are in `.data/` in the project, so no other project can replace them.

**Time travel.** Every published run has three snapshot ids in its `complete` record. `AT (VERSION => <snapshot id>)` after a table name reads the table as it was then. This works because Iceberg never changes a file, and nothing expires old snapshots.

## Why it is built this way

- **The gate does not use the extension.** DuckDB can read a branch snapshot through the catalog too; the spike tried it. But then the decision to publish would depend on a file that is awkward to pin ([ADR-0008](../adr/0008-run-audit-and-publish.md)).
- **DuckDB and not Spark or Trino.** The data fits on one machine. An engine without a server means no service to start, and a check can be tested with a few rows in memory.
- **Checksums and not committed files.** The three files are about 100 MB per platform, too much for a repository. The price: a platform without checksums is refused. There are lines for Windows and Linux on x64.
- **Time travel and no rollback.** Setting `main` back would leave the cursor past rows that are gone. It would also be a write to `main` outside the publish step.

## What breaks without it

| Without | What happens | Test |
| --- | --- | --- |
| `READ_ONLY` | A query changes published rows | `test_the_attached_catalog_is_read_only` |
| Only one `SELECT` | A second attachment, made by the same command, writes | `test_a_second_attachment_made_by_the_same_command_cannot_write` |
| The list of table functions | A `SELECT` moves `main`; on bronze, the writer stops for good | `test_no_table_function_in_a_select_commits_to_a_table` |
| The checksums | A new, untested build is used | `test_a_changed_file_is_refused` |
| Automatic loading switched off | A download in the middle of a run | `test_project_connections_never_fetch_an_extension_by_themselves` |
| `init` checking them first | The lake is set up with an unknown build | `test_init_stops_on_a_mismatch_before_it_touches_the_lake` |

One weakness is known. DuckDB 2.0.1 cannot read a table that has only the empty first snapshot. `query` turns the error into an explanation, and `test_a_table_that_never_had_a_row_gets_an_explanation` will fail on the day that a newer DuckDB can do it.

The checks are compared across both ways of reading: `test_the_query_in_the_report_returns_the_offending_rows` runs the query of an incident report through the catalog and expects the rows that the gate found.

## Questions an interviewer may ask

1. **Why two ways to read the same tables?** The gate must be independent of an extension without versions. A person wants plain SQL on the catalog. If the two ever disagree, that is itself a finding.
2. **What stops a user of `query` from writing?** Three things: the attachment is read-only, the command runs one `SELECT` and nothing else, and that `SELECT` may call only table functions that are known to read. The storage credentials that the catalog hands out would allow it. So this guards against mistakes, not against somebody who connects in another way.
3. **How do you get a consistent view of three tables?** Take the three ids from one `complete` record and use `AT (VERSION => ...)` on each table. `main` of the three tables moves in three commits.
4. **Why is bronze stored as JSON if you want to query it?** Bronze is there to keep everything, not to be fast. Its JSON can be read with `->>`, as the examples in these notes do.
5. **Why does a check return rows and not true or false?** The rows are the evidence. They go into the run record and the incident report, and a passing check is simply an empty result.

## Look for yourself

First get the snapshot ids of the published runs. Then count the lines as they were at the first and at a later one:

```powershell
uv run ledgerlake query "SELECT seq, lines_snapshot_id FROM ops.audit_runs WHERE state = 'complete' ORDER BY seq"
uv run ledgerlake query "SELECT count(*) AS lines FROM silver.journal_lines AT (VERSION => <snapshot id>)"
```

Try to write. The message says that `query` is read-only:

```powershell
uv run ledgerlake query "UPDATE silver.accounts SET balance_minor = 0"
```
