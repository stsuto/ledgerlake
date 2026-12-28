# M3a: checkpoint and recovery

Commit: `9565261`. Date: 2026-12-28. Verifier: signed off at `d5e32d1`, on its second pass. The commit after that (`9565261`) adds only its own tests.

A run now compares silver with Postgres at one exact point, and a run that dies while it publishes is finished by the next one. Only one run can be active. There are 459 tests, and all pass on this machine and on Linux in CI ([run 52350743246](https://github.com/stsuto/ledgerlake/actions/runs/52350743246), at `3cddc4d`).

## 1. Not done, shortcuts and known gaps

What can still go wrong:

- **The commits of 3a have one CI run between them.** They were pushed together, after the check-in, and GitHub runs once per push. The commits in between were checked only locally.
- **One blocked source transaction still blocks every later run.** `resolve` is milestone 3b. This now includes S1 and S2: if change capture loses a change, every run is blocked until `dev down`. That is better than before, when such a loss was silent.
- **A run holds up the source while it waits for an open writer.** New writers queue behind it. The wait for each of the three table locks ends after `--checkpoint-timeout`, 120 seconds by default, so one open session costs two minutes and the worst case is six. Question 2.
- **Two runs can still overlap for a moment.** A run that loses its connection has lost its lock without being told. It asks twice: after the long wait, and before it publishes. If the lock goes while it writes its branches, one of the two runs can end with "another process committed to the lake at the same moment". Nothing wrong is published, and running again works.
- **A publish that is half done and cannot go on needs a person.** The spec accepts this. It needs two active runs, which the lock prevents.
- **A run started right after a killed one can be refused.** Postgres needs a moment to notice that the connection is gone. If the killed run was waiting for its table locks, that takes until the limit above. Start it again.

Weaker than it could be:

- **Every run writes a row to the source,** also when nothing changed, and that row holds every account's balance. Fine at this size.
- **`source_checkpoints` is checked by C5 but not locked.** The role may lock only the three ledger tables, as the spec says.
- **The lock is per source database.** Two sources feeding one lake would not exclude each other. There is one of each.
- **`ledgerlake run` does not say that it finished an earlier publish.** The run records do.
- **The moved-slot experiment is not a test.** I ran it once on a real stack (ADR-0009). The test drops a transaction from bronze instead, because a moved slot spoils the stack for every test after it.
- **Some tests of the checkpoint's wait were written after the code.** The mutation tables in ADR-0009 and ADR-0010 are the evidence that they fail for the right reason.
- **`--checkpoint-timeout` does not check its value.** More than 2,147,483 seconds, which is 25 days, ends in a traceback before anything is done. Zero or less counts as one second, but the message repeats the number you gave.
- **CLAUDE.md and KICKOFF.md still describe the state before this milestone.** I left them for your answer, as before.

No TODO is in the code.

## 2. Acceptance criteria

| Criterion (copied from SPEC.md) | Met? | Test that proves it |
| --- | --- | --- |
| a run writes a checkpoint, with C5 inside it, and S1 and S2 pass against it | Yes | `tests/source/test_checkpoint.py`; `test_a_run_right_after_traffic_waits_for_all_of_it` in `tests/integration/test_end_to_end.py`; `tests/unit/test_audit_checks.py`; for "inside it", the verifier's `test_m3a_c5_inside_the_checkpoint.py` |
| run records have `seq` and the three states | Yes | `tests/integration/test_run.py`, `tests/integration/test_recovery.py`; under a race, the verifier's `test_m3a_run_records_in_a_race.py` |
| tests kill the run after each publish commit and before the `complete` record, and the next run ends with no duplicate and no missing row | Yes | `tests/integration/test_run_killed.py`: six crash points, and a recovery that is killed twice; the verifier's `test_m3a_run_killed_anywhere.py`, which kills from outside |
| two runs started at once: the second refuses | Yes | `tests/source/test_run_lock.py`; `test_a_second_run_is_refused_while_the_first_is_active` in `test_run.py`; the verifier's `test_m3a_runs_at_once.py`, with four real processes |
| a run whose lock was lost does not publish, and the next run succeeds | Yes | `test_a_run_that_lost_its_lock_does_not_publish_and_the_next_one_does` in `test_run.py`; the verifier's `test_m3a_runs_at_once.py` |

## 3. Verifier's findings

First pass, at `c66fff8`: signed off, with all five criteria met. It repeated the crash and concurrency tests 1,000 times in total without a failure, and broke the code in 22 ways.

| Finding | Status |
| --- | --- |
| A run that had lost its lock could make the run that holds it fail, with a traceback (5 of 8 rounds). Nothing wrong was published | Fixed in `d5e32d1`: the lock is checked before the first write. The same experiment then went well in 6 of 6 rounds. A smaller gap is left, see section 1 |
| The wait for the checkpoint's table locks had no limit and stopped every new writer | Fixed in `d5e32d1`: limited by `--checkpoint-timeout` |
| "C5 inside it" was not proven: my tests passed with C5 outside the locks. The code was right | Closed by the verifier's test |
| A unique `seq` and "closed once" were proven only for calls one after the other. The code was right | Closed by the verifier's test |
| It suspected that no run would find its checkpoint after 2^32 transactions, and could not check it | It was right. Fixed in `d5e32d1`, with a test on a Postgres past that point |
| A dropped connection ended in a traceback | Fixed in `d5e32d1`: a message and exit code 1 |
| My crash tests could not be repeated on one stack, because their seeds were fixed | Fixed in `d5e32d1` |
| Linux and CI could not be checked | Closed after the check-in: all three CI jobs passed at `3cddc4d` |

Second pass, at `d5e32d1`, on the fixes only: signed off. The run that holds the lock published in 10 of 10 rounds. It took each fix out again and saw a test fail, except for the limit on the lock wait: without it, my test hangs instead of failing. It wrote one that fails. It also found the two low points about `--checkpoint-timeout` in section 1: the value that is too large, and the three waits that add up.

Its tests are committed unchanged in `9e4807a` and `9565261`: six files, 21 tests.

## 4. Decisions made

- [ADR-0009](../adr/0009-checkpoint-and-source-consistency.md): the checkpoint, C5, S1 and S2.
- [ADR-0010](../adr/0010-one-run-at-a-time-and-recovery.md): the lock, the `publishing` record and the recovery.
- `SPEC.md` is at version 0.8 (`0c36cd9`, the recovery rule after it, and `f7eb33f`). No criterion changed. New:
  - Which publish is recovered. Spec 0.7 said "if the newest record is `publishing`". A run without its lock can append `blocked` after that record and hide it, so the rule now looks at each run's own records.
  - A publish is closed once. Otherwise a run that was overtaken could move the cursor back.
  - Every run applies at least its own checkpoint. "Nothing to apply" no longer exists.
  - The option `--checkpoint-timeout`, and what happens when the time is up.

An agent built the checkpoint with S1, S2 and C5 in one worktree. I built the lock, the run records and the recovery in another, and merged the two.

## 5. Changes to existing tests

None was deleted or skipped. The verifier compared them all and judged none weaker.

- **"Nothing to apply" is gone,** so two tests in `test_run.py` have new names and check that an idle run publishes only its checkpoint and leaves the three snapshots alone. One case in `test_cli.py` went with it.
- **A publish writes two records,** so the expected records changed in `test_run.py` and `test_end_to_end.py`.
- **More checks fail on the same fault:** `I1` is now `I1, S1, S2`, and `I8` is now `I8, S1, S2`, because these tests break bronze or silver and not the source.
- **The test of a lost race** now runs for the first and the last table and checks that nothing moved.
- **`test_publish.py`** has a small helper for the two halves of a publish, which are separate functions now.
- **The test stack's settings stay in the environment** for the whole session (`tests/compose_stack.py`), so that a run finds the test's Postgres. `LEDGERLAKE_TEST_SHARD` lets several test processes run at once, each with its own stack.

## 6. Try it yourself

Kill a run in the middle of its publish and let the next one repair it. From the repository folder, in PowerShell, with Docker Desktop running. About three minutes.

```powershell
uv run ledgerlake dev up
uv run ledgerlake dev seed --seed 1 --operations 20
uv run ledgerlake run
uv run ledgerlake dev seed --seed 2 --operations 20
```

Now a run that dies after the second of its three tables, and a look at what readers see:

```powershell
$env:LEDGERLAKE_CRASH_POINT = "publish.after_journal_entries"
uv run ledgerlake run
Remove-Item Env:LEDGERLAKE_CRASH_POINT
uv run python -m lake.query "SELECT count(*) AS entries_without_lines FROM silver.journal_entries e WHERE NOT EXISTS (SELECT 1 FROM silver.journal_lines l WHERE l.entry_id = e.id)"
```

The run ends with "crash point publish.after_journal_entries: stopping the process", and perhaps a line from Arrow about S3, which is harmless. The query shows 61: that many entries are published without their lines. Then run once more and repeat the query:

```powershell
uv run ledgerlake run
uv run python -m lake.query "SELECT count(*) AS entries_without_lines FROM silver.journal_entries e WHERE NOT EXISTS (SELECT 1 FROM silver.journal_lines l WHERE l.entry_id = e.id)"
```

The run finishes the dead run's publish and then says `published, 1 source transactions`, which is its own checkpoint. The query shows 0. `uv run ledgerlake dev down` removes everything.

## 7. Be ready to explain

1. **Three tables are three commits. What if the process dies between them?** The run first writes a `publishing` record with its three target snapshots. The next run reads it and moves the tables that are not there yet. `finish_publish` in `lake/applier/publish.py`; `tests/integration/test_run_killed.py`.
2. **How can you compare a moving database with a copy that lags behind?** The run locks the ledger tables for a moment, reads the totals and writes a row in the same transaction. That row travels through change capture. When it has arrived, everything the totals include has arrived too. `take_checkpoint` and `wait_for_checkpoint` in `lake/applier/checkpoint.py`.
3. **Why does a run ask again whether it has the lock?** Postgres releases an advisory lock when the connection ends, and does not tell the client. Another run may have started. `holds_run_lock` in `lake/applier/lock.py`, called twice in `lake/applier/run.py`.

## 8. Questions for you

1. **May I push `main`, so that CI runs on Linux?** Answered on 2026-12-28: yes. Pushed, and CI is green.
2. **Is 120 seconds right as the longest time that a run may hold up new writers?** Suggested answer: yes for this project, because the seeder's transactions take milliseconds. A real ledger would want a few seconds, and a separate option for it.
3. **May I update "Current state" in CLAUDE.md and the status in KICKOFF.md when you accept this check-in?** Suggested answer: yes, as before.
