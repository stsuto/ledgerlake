# ADR-0010: one run at a time, and a publish that a later run can finish

Date: 2026-12-28. Status: accepted for milestone 3a; the owner reviews it with the M3a check-in.

## 1. Context

Publishing three tables is three commits. A run that dies between them left silver half published in milestone 2, and usually blocked every later run (ADR-0008). The spec fixes the cure: a lock, a `publishing` record before the first commit, and a recovery at the start of the next run. It leaves open which record means "unfinished", what a run does that lost its lock in the middle of a publish, and what "the second run refuses" looks like.

## 2. Options

**The lock**

- **A. A row in `ops.audit_runs` that says "running".** A killed run leaves it there, and somebody has to decide when it is stale.
- **B. A Postgres advisory lock on one connection.** Postgres releases it when the connection ends, for whatever reason. A run can lose it without being told.

**Which publish is unfinished**

- **A. The newest record, if it is `publishing`.** This was the rule of spec 0.7. Run A loses its lock, run B takes over and writes `publishing`, A notices and appends `blocked`, B dies. The newest record is A's `blocked`, and B's publish is never finished.
- **B. Every `publishing` record without a later record of the same run.**

**How a publish is closed**

- **A. Whoever moves the last table appends `complete`.** A run that lost its lock and is overtaken appends its `complete` late. It is then the newest one, with an old cursor, and the next run applies rows again that silver already has.
- **B. Append only if no record has closed the publish yet, in one step with the look.**

## 3. Decision

**B, B and B.**

- `lake/applier/lock.py` takes the lock with `pg_try_advisory_lock`, on an autocommit connection as `ledger_run`. The checkpoint uses the same connection. A run that does not get the lock ends at once with exit code 1 and leaves no record.
- A run asks Postgres twice, on that same connection, whether its session still has the lock: after the wait for its checkpoint, before it writes a branch, and again before it publishes. An error means no.
- `lake/applier/publish.py` has `finish_publish(record)`. The run that wrote the record and a run that recovers it both call it, so there is one path to test and to read. It moves each table that is not at its target yet, then closes the publish.
- `close_publish` in `lake/applier/run_records.py` copies the `publishing` record and changes the state. It looks and appends on one loaded table, and the table has no commit retries, so a record that arrives in between makes the append fail.
- If the first table cannot be moved, nothing has moved, and the publish is closed as `blocked`. If a later one cannot, the `publishing` record stays and every later run stops at it. `ledgerlake run` then says that a person has to look.

## 4. Consequences

- A killed run costs nothing but time. The next run finishes its publish and then does its own work.
- Recovery does not audit again. It publishes the three snapshots that passed.
- Two runs that overlap disturb each other although each writes only to its own branch: every commit to a table changes that table's metadata, and the catalog refuses a commit that was made on older metadata. The first version asked for the lock only before the publish. The verifier showed that a run without a lock could then make a commit of the run that has it fail, in 5 of 8 rounds. With the check after the wait, the holder published in 6 of 6. A lock lost while a run writes its branches can still do it. The late commit then changes nothing, `ledgerlake run` says so, and running again works.
- There is a small gap between the last lock check and the first commit. A lock lost there is not noticed; the ancestor check and the catalog's own requirement are what is left. `finish_publish` can be run by two processes at once, and both end with the same result.
- The lock is per source database and says nothing about the lake. Two source databases that fed one lake would not exclude each other. There is one of each.
- Postgres needs a moment to notice that a killed run's connection is gone. A run started in that moment is refused; starting it again works.
- Harder: a publish that is half done and cannot go on has no command to resolve it. The MVP accepts that, because it needs two active runs, which the lock prevents.

## 5. How to break it

Each of these was tried, and the named test failed. The tests are in `tests/integration/`, except where a path is given.

| Change | Test that fails |
| --- | --- |
| Do not recover | `test_run_killed.py`: `test_the_run_after_a_killed_one_loses_and_repeats_nothing`, at every step after the `publishing` record. Without recovery the next run is blocked by I8 or S1 |
| Write `complete` before the tables move | the same test, step `publish.after_accounts` |
| Recover only if the newest record of all is `publishing` | `test_recovery.py`: `test_only_a_publish_that_nobody_closed_is_unfinished` |
| Close a publish without looking whether it is closed | `test_recovery.py`: `test_a_publish_is_closed_only_once` |
| Do not expect that another run has finished the publish | `test_recovery.py`: `test_a_run_that_was_overtaken_does_not_move_the_cursor_back` |
| Record a half-done publish as `blocked` | `test_recovery.py`: `test_a_publish_that_cannot_be_finished_stops_every_later_run`; `test_run.py`: `test_a_publish_rejected_half_way_is_not_recorded_as_blocked` |
| Give a `blocked` record the cursor of after the publish | `test_recovery.py`: `test_a_publish_that_cannot_move_its_first_table_is_closed_as_blocked` |
| Ignore the answer of `pg_try_advisory_lock` | `tests/source/test_run_lock.py`: `test_a_second_run_is_refused_until_the_first_has_ended`; `test_run.py`: `test_a_second_run_is_refused_while_the_first_is_active` |
| Do not check the lock before publishing, or not after the wait | `test_run.py`: `test_a_run_that_lost_its_lock_does_not_publish_and_the_next_one_does`, one case for each |
| Allow commit retries on `ops.audit_runs` | `tests/verification/test_m3a_run_records_in_a_race.py`, the verifier's. Two runs could then write the same `seq`, or close one publish twice |
| Do not look at all three tables before the `publishing` record | `test_run.py`: `test_a_run_that_lost_the_race_records_that_it_was_blocked` |

## 6. Interview questions

1. **Three tables, three commits: how is that safe?** The run writes down its three targets first. Each move can be repeated, so whoever reads the record can finish the job. A reader that needs one consistent view takes the snapshot ids from the latest `complete` record.
2. **Why an advisory lock and not a "running" flag?** Postgres drops the lock with the connection. A flag would survive a crash, and then someone has to guess whether its owner is alive.
3. **What if the lock is lost in the middle of a run?** The run asks for it again before it writes its branches and before it publishes, on the same connection. If it is gone, the run records `blocked` and moves nothing.
4. **And if it is lost after that check?** Then two runs may finish the same publish. Moving a table to a snapshot it already has does nothing, and only one of them can write the closing record.
5. **Why does recovery not run the audit again?** The record names snapshots, and snapshots never change. They passed before the record was written.
