# ADR-0009: the checkpoint, and comparing silver with the source

Date: 2026-12-28. Status: accepted for milestone 3a; the owner reviews it with the M3a check-in.

## 1. Context

Until now a run published whatever had arrived in bronze, and its checks looked at silver alone. A source transaction that never reached bronze leaves no trace there: what remains is balanced, and no key is repeated. Only a comparison with Postgres shows the loss, and Postgres moves on while the lake lags behind. The spec fixes the answer: a checkpoint row that travels through change capture. It leaves open how the run waits for it, where the contract of the source schema is written, how the numbers reach the checks, and how all of this is tested without Debezium.

## 2. Options

**How the two sides are compared at the same point**

- **A. Compare with Postgres as it is now, and allow a small difference.** There is then no difference that is surely an error.
- **B. A `REPEATABLE READ` snapshot, without locks.** Its numbers agree with each other. But a source transaction that is open at that moment has no fixed side: the snapshot does not include it, and it can still commit before the checkpoint row.
- **C. Table locks, then the numbers and the checkpoint row in one transaction.** Writers wait for a moment. Every source transaction is wholly before or wholly after it.

**How the run waits**

- **A. Read everything that is pending and assemble it, again and again.** Simple, and each poll reads all of it.
- **B. Look for the checkpoint's END marker first, and assemble only when it is there.**

**Which numbers the checks use**

- **A. The captured checkpoint row in bronze.**
- **B. What the run read in the checkpoint's transaction, kept in memory.**

**How the source contract is written**

- **A. Derived from the SQL files or from a fresh database.** It would follow every change of the source, and so never object to one.
- **B. A Python constant that names each column, its type and NOT NULL.**

## 3. Decision

**C, B, B and B.**

- `lake/applier/checkpoint.py` has `take_checkpoint` and `wait_for_checkpoint`. The lock is the first statement. It waits for every open writer, so what those writers commit is in the numbers.
- C5 is `lake/audit/checks/C5.sql`, and its contract is `SOURCE_CONTRACT` in `lake/audit/source_schema.py`. It runs in Postgres under the locks. When it finds a column, the transaction rolls back, and the run appends a `blocked` record without having read bronze.
- `wait_for_checkpoint` returns the source transactions up to and including the checkpoint. `assemble` already stops at the first incomplete one, so if the checkpoint is in its result, so is everything before it. What committed after the checkpoint stays for the next run, even when it is in bronze already: the numbers do not include it.
- When the time is up, `CheckpointNotCaptured` says which of two things is wrong: the END marker has not arrived, or a source transaction, which it names, is missing events. There is no run record, because nothing was found out about the data.
- S1 and S2 are SQL files like I1 and I8. They get the checkpoint as two small tables, `checkpoint_totals` and `checkpoint_balances`. Totals travel as whole-number decimals and are compared as 128-bit integers, because a sum of 64-bit amounts can outgrow 64 bits.
- S2 compares two things with the checkpoint: the balance from the lines, and the cached `balance_minor`. Lines and account images come through different topics, and either can be missing.
- The check for snapshot-read events now comes after the wait, so it sees everything that arrived before the checkpoint.

**How it is tested.** `tests/integration/recorded_source.py` writes the recorded ledger to a real Postgres. Tests replace one name, `take_checkpoint` in `run.py`, with a version that takes the real checkpoint and then puts its two messages into the test's own bronze, as Debezium and the bronze writer would. The end-to-end tests use the real pipeline and replace nothing.

## 4. Consequences

- A run no longer has to be told when the traffic has arrived. It waits by itself.
- An idle run publishes one source transaction, its checkpoint. The three tables keep their snapshots, but the comparison still happens, so a run on a quiet system is a check of the whole pipeline.
- S1 and S2 fail together with other checks. An entry that is broken on the way fails I1, I6, I7, S1 and S2. An entry that is broken in the source and arrives as it is fails I1 and I6 only. (I6 and I7 came in milestone 3b.)
- Harder: every run writes a row to the source, and that row holds every balance. That is fine at this size and would not be with millions of accounts.
- Harder: the checkpoint holds up all writers while it waits for the slowest open one. The wait for each of the three locks ends after `--checkpoint-timeout`, and so does the hold-up. Without that limit, one forgotten session and one run stopped the source for good (found by the verifier). The three waits add up, so with the default of 120 seconds writers can stand still for two minutes behind one open session, and for six in the worst case. A run that is killed while it waits stays in line until the limit, because its session in Postgres does not notice.
- The checkpoint's transaction id is cut to 32 bits, because that is all that change capture sends. After 2^32 transactions the two would otherwise never be equal, and no run would find its checkpoint (suspected by the verifier). Tried on a Postgres whose counter was set past 2^32: `pg_current_xact_id()` gave 4294968050, and the BEGIN message of `pgoutput` said 754.
- `source_checkpoints` is checked by C5 but not locked: `ledger_run` may not lock it, and the spec locks the three ledger tables only. A change to it between C5 and the insert is found by the next run.
- If one of the three ledger tables does not exist at all, the lock fails before C5 runs. `take_checkpoint` then runs C5 by itself, so that the run is blocked with a record like any other schema change.
- The slot that is moved by hand, which milestone 2 could not notice (ADR-0005), is noticed now. Tried once on a stack of its own: Debezium stopped, 13 entries written, `pg_replication_slot_advance`, Debezium started. The next run was blocked by S1 and S2 and `main` did not move. The test for this drops a whole transaction from bronze instead, because a moved slot spoils the stack for every test after it.
- A `blocked` run on S1 or S2 stays blocked. The lost transaction does not come back, and `resolve` will not apply to it.

## 5. How to break it

Each of these was tried, and the named tests failed.

| Change | Test that fails |
| --- | --- |
| Take no locks | `test_checkpoint.py`: `test_a_checkpoint_waits_for_a_writer_and_then_includes_its_rows`, `test_a_writer_waits_for_an_open_checkpoint`, `test_checkpoints_during_traffic_are_consistent_and_never_deadlock` |
| Lock `accounts` first | `test_checkpoint.py`: `test_checkpoints_during_traffic_are_consistent_and_never_deadlock` |
| Do not limit the wait for the locks | `test_run.py`: `test_a_run_gives_up_on_a_writer_that_stays_open_and_lets_the_others_go_on`, which then never ends |
| Keep all 64 bits of the transaction id | `test_checkpoint.py`: `test_a_checkpoint_has_the_transaction_id_that_change_capture_sends` |
| Run C5 before the locks are taken | `tests/verification/test_m3a_c5_inside_the_checkpoint.py`, the verifier's |
| Go on when C5 finds a column | `test_checkpoint.py`: `test_any_other_schema_change_fails_and_leaves_no_checkpoint`, all seven cases |
| C5: accept a new column that is NOT NULL | `test_any_other_schema_change_fails_and_leaves_no_checkpoint`, case `new not null` |
| C5: refuse every new column | `test_checkpoint.py`: `test_a_new_nullable_column_passes` |
| C5: start from the source's columns only | `test_any_other_schema_change_fails_and_leaves_no_checkpoint`, cases `dropped` and `renamed` |
| Accept the checkpoint's END marker without looking at what comes before it | `test_run.py`: `test_a_run_waits_for_every_transaction_before_its_checkpoint` |
| Read past the checkpoint | `test_run.py`: `test_a_run_stops_at_its_checkpoint` |
| Leave the cursor before the checkpoint | `test_run.py`: `test_an_idle_second_run_publishes_its_checkpoint_and_no_new_snapshot` and three more |
| Leave S1 and S2 out of the gate | `test_run.py`: `test_a_source_transaction_that_never_reached_bronze_blocks_the_run` |
| S1: join from one side only, either one | `test_audit_checks.py`: `test_s1_fails_a_currency_that_only_one_side_has` |
| S1: do not compare the line count | `test_audit_checks.py`: `test_s1_names_each_total_that_differs`, case `split line` among others |
| S1: compare as floating-point numbers | `test_audit_checks.py`: `test_s1_compares_totals_that_do_not_fit_in_64_bits_to_the_last_unit` |
| S2: join from one side only, either one | `test_audit_checks.py`: `test_s2_names_each_account_that_differs`, case `missing account` or `extra account` |
| S2: leave out the cached balance | the same test, case `old account image` |
| S2: leave out the balance from the lines | the same test, case `missing lines` |
| S2: ignore the normal side | `test_audit_checks.py`: `test_sound_rows_pass_every_check` |

## 6. Interview questions

1. **Why a row in the source and not a timestamp or an LSN?** The row goes through the same pipeline as the data. When it has arrived and everything before it is complete, the run knows that it has all the numbers include. A timestamp says nothing about commit order.
2. **Why the locks?** So that no source transaction is half inside. A writer that is open when the numbers are read could commit before the checkpoint row and still be missing from them. The lock waits for it.
3. **Why can the checkpoint not deadlock with the seeder?** Both touch the tables in the same order: entries, lines, accounts. With the order turned round, the test with traffic ends in a deadlock.
4. **Why not read the numbers from the captured row?** That row came through the pipeline that is being judged. The run compares with what it read in Postgres itself.
5. **What do S1 and S2 find that I1 and I8 cannot?** A transaction that is missing as a whole. What is left is balanced and has no repeated key.
