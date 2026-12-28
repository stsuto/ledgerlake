# ADR-0008: one run: branches, two checks, publish, and what milestone 2 leaves out

Date: 2026-12-28. Status: accepted for milestone 2; the owner reviews it with the M2 check-in.

## 1. Context

Milestone 2 needs a run with branch, audit and publish steps, two checks and no checkpoint. The full design in the spec adds a lock, a `publishing` state and a recovery in milestone 3a. This record says which parts exist now, how the checks get their data, and what happens where the missing parts would act.

## 2. Options

**How much of the publish protocol to build now**

- **A. The `publishing` record without the recovery.** The record would promise that a later run finishes the publish, and none would.
- **B. The states `complete` and `blocked` only.** A publish that dies half way leaves no record; the next run finds out through the audit.

**How a check gets its data**

- **A. DuckDB reads the branch snapshot through the catalog.** Works (ADR-0001, question 7), but the gate would depend on the extension that is awkward to pin.
- **B. A PyIceberg scan by snapshot id, handed to an in-memory DuckDB as Arrow.**

**How the run finds the events of a source transaction**

- **A. All change events with an LSN above the cursor.** Loses rows: source transactions overlap, so one that commits after the cursor can have events before it.
- **B. The END markers above the cursor, then every event with one of their transaction ids.**

## 3. Decision

**B, B and B.**

- `lake/applier/run.py` is the whole run, top to bottom. Each step is one module: `bronze_reader`, `assembly` and `silver_rows` (ADR-0007), `branches`, `lake/audit/gate.py`, `publish`, `run_records`.
- A check is one SQL file that returns the rows breaking its rule. An empty result is a pass. `check_results` in the run record holds the offending rows.
- I1 starts from the lines with outer joins. A line without its entry or its account fails the check instead of dropping out of an inner join.
- The publish step checks all three tables for ancestry before it moves the first. Each move repeats the check on the metadata it commits from, and the catalog refuses the commit if `main` moved since.
- `ops.audit_runs` has all the columns of the spec now. Those for checkpoints, quarantine and degraded accounts stay empty until 3a and 3b.
- `seq` is computed from the same loaded table that is appended to, and the table has no commit retries, so two runs cannot write the same number.

Both reads of bronze use one snapshot id, because the bronze writer may commit in between.

## 4. Consequences

- **A run that dies while it publishes can need `dev down` until milestone 3a.** The verifier killed it at each step. After the first commit (accounts) the next run heals it, because accounts are upserted. After the second, readers see entries without their lines, and every later run is blocked by I8. After the third, silver is right, but there is no `complete` record, and every later run is blocked by I8. Nothing is published twice, and nothing repairs it either.
- **Two runs at once are not refused.** The ancestor check and the catalog stop the later one at the first table that both want to move. If the two runs changed different tables, that can be after a table has moved, and a person has to look. The advisory lock comes in 3a.
- A run without a checkpoint does not know what it has not seen. It publishes what bronze holds, and if capture has stopped it says "nothing to apply" and exits 0. S1 is the check that will notice.
- One blocked source transaction blocks every later run, because `resolve` comes in 3b. Until then the way out is `dev down`.
- DuckDB 2.0.1 cannot read a table that has only the empty first snapshot ("Invalid Avro file block count or size"). A reader who comes before the first publish gets an error; `lake/query.py` explains it. PyIceberg reads such a table, so the run and the audit are not affected.
- The gate reads all of silver on every run. That is fine for this size and is the price of checks that look at the whole ledger.

## 5. How to break it

- Remove the ancestor check: `test_a_stale_run_cannot_replace_what_another_run_published` in `tests/integration/test_publish.py`.
- Check ancestry only when moving each table: `test_one_stale_table_stops_all_three`.
- Choose events by LSN: `test_two_runs_apply_what_arrives_in_two_parts` in `tests/integration/test_run.py`.
- Break one amount in bronze: `test_an_unbalanced_entry_blocks_the_run_and_main_does_not_move`.

## 6. Interview questions

1. **What does a reader see while a run is writing?** The old snapshot. The run's commits are on a branch, and `main` moves only after the audit has passed.
2. **Why is the ancestor check needed if the catalog rejects conflicts?** The catalog only knows that `main` has not moved since the table was loaded. A run that branched from an older `main` and loads the table now would pass that test and still replace newer rows.
3. **Why does an entry applied twice need its own check?** It is still balanced, and so is the whole ledger. Only the repeated key shows it.
4. **Why not select events by LSN?** A transaction's position in the stream is its commit, but its rows were written earlier, among the rows of others. An event below the cursor can belong to a transaction above it.
5. **What if the process dies in the middle of a publish?** Three tables are three commits. In milestone 2 the next run is blocked by I8, unless only the accounts had moved. Milestone 3a writes a `publishing` record first, so that the next run can finish the job.
