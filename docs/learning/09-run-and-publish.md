# 09: the run, publishing and recovery

## In short

`ledgerlake run` writes new rows to a hidden branch, checks them, and only then moves the published tables to them. Moving three tables takes three commits, so the run first writes down what it is about to do, and any later run can finish the job.

## What it does

The pattern is **write-audit-publish**. Readers use the branch `main` of the silver tables. A run never writes rows to `main`. It writes to a branch, audits exactly the snapshots that would be published, and then moves `main` to them. If anything fails before that, readers notice nothing.

## How it works

[run.py](../../lake/applier/run.py) is the whole run, from top to bottom:

1. **Lock.** `run_lock` in [lock.py](../../lake/applier/lock.py) takes a Postgres **advisory lock**: a lock on a number that all runs agree on. A second run is refused at once.
2. **Recover.** `recover` finishes a publish that a dead run left behind. Then the old audit branches are dropped.
3. **Checkpoint,** and wait until it has arrived ([08](08-checkpoint.md)). After the wait, the run checks that it still has the lock.
4. **Decide what to apply.** Resolved transactions are set aside, C4 runs, then the row contracts. What is rejected goes to quarantine ([10](10-contracts-and-audit-gate.md), [11](11-quarantine-resolve-and-reports.md)).
5. **Write.** `write_branches` in [branches.py](../../lake/applier/branches.py) creates `audit_<run id>` on all three tables, then upserts accounts and appends entries and lines.
6. **Audit.** `audit` checks the three branch snapshots. A failure means an incident report and a `blocked` record.
7. **Publish.** Check the lock and the ancestry of all three tables, write a `publishing` record, move the tables, write a `complete` record.

### Publishing, step by step

The code is in [publish.py](../../lake/applier/publish.py) and [run_records.py](../../lake/applier/run_records.py). `ops.audit_runs` gets one new row for each change of state.

| Step | If the process dies right after it |
| --- | --- |
| `publishing` record, with the cursor and three snapshot ids | The next run moves all three tables |
| `main` of accounts moves | The next run moves the other two |
| `main` of entries moves | The next run moves the last one |
| `main` of lines moves | The next run only writes `complete` |
| `complete` record | Nothing is left to do |

`finish_publish` is the same function for the run itself and for a recovery. Each step can be repeated: a table that is already at its target is left alone, and `close_publish` writes the closing record only if there is none.

**Two protections when `main` moves.** `move_main` loads the table once. It requires that the current `main` is an **ancestor** of the target, which means that the target was built on top of it. The commit then carries the requirement that `main` has not moved since that load, and the catalog checks this. The first protects against a run that started from an old `main`. The second protects against a change in the last moment.

## Why it is built this way

- **An advisory lock and not a "running" flag in a table.** A flag outlives a crash, and someone has to guess whether its owner is alive. Postgres drops the lock when the connection ends ([ADR-0010](../adr/0010-one-run-at-a-time-and-recovery.md)). The other side: a run can lose its lock without being told, so it asks again after the wait and before it publishes.
- **A record before the first move, and not a rollback after a crash.** Going forward needs only the three ids. Going back would be a write to `main` that no audit has seen.
- **"Unfinished" is asked per run.** An unfinished publish is a `publishing` record without a later record of the same run. The newest record alone can mislead: a run that lost its lock may write `blocked` after another run's `publishing`.
- **Recovery does not audit again.** The record names snapshots that passed, and a snapshot never changes.

## What breaks without it

| Without | What happens | Test |
| --- | --- | --- |
| Branches | Readers see rows before the audit | `test_a_branch_is_invisible_until_it_is_published` |
| The `publishing` record and recovery | A crash leaves entries without lines, and later runs are blocked | `test_the_run_after_a_killed_one_loses_and_repeats_nothing` |
| The ancestor check | A stale run replaces newer rows, silently | `test_a_stale_run_cannot_replace_what_another_run_published` |
| The lock check before publishing | Two runs publish at once | `test_a_run_that_lost_its_lock_does_not_publish_and_the_next_one_does` |
| Closing a publish only once | A late `complete` moves the cursor back | `test_a_run_that_was_overtaken_does_not_move_the_cursor_back` |

The second test kills a real process at six named steps. After the next run, silver equals Postgres row for row. The verifier added `test_a_run_killed_from_outside_at_any_step_costs_the_next_run_nothing`.

## Questions an interviewer may ask

1. **Three commits are not atomic. What can a reader see?** For a moment, or after a crash until the next run, new accounts with old lines. A reader that needs one consistent view takes the three snapshot ids from the latest `complete` record.
2. **The catalog rejects conflicts. Why check ancestry too?** The catalog knows only that `main` has not moved since the table was loaded. A stale run that loads the table now would pass, and would still replace rows that it never saw.
3. **What if the lock is lost after the last check?** Then two processes may finish the same publish. Moving a table to where it is already does nothing, and only one of them can write the closing record.
4. **Can a publish get stuck?** Yes, if the first table has moved and a later one is refused. The `publishing` record stays, every run stops there, and a person has to look. It takes two active runs, which the lock prevents.
5. **Where does the next run start?** At the cursor in the latest `complete` record. A blocked run leaves the cursor alone, so the next one reads the same transactions again.
6. **Why does a failed check not roll anything back?** There is nothing to roll back. `main` never moved.

## Look for yourself

The history of all runs. A published run has two rows, `publishing` and `complete`:

```powershell
uv run ledgerlake query "SELECT seq, left(run_id, 8) AS run, state, reason, cursor_lsn FROM ops.audit_runs ORDER BY seq"
```

Kill a run after its first table, look at the records, and let the next run finish it:

```powershell
$env:LEDGERLAKE_CRASH_POINT = "publish.after_accounts"; uv run ledgerlake run
Remove-Item Env:LEDGERLAKE_CRASH_POINT; uv run ledgerlake run
```
