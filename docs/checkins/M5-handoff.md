# M5: handoff to the session that builds milestone 5a

Written on 2026-12-30. Nothing of milestone 5 is built. The spec is approved at version 0.13. The owner starts the session by pasting this:

```text
Read CLAUDE.md and docs/checkins/M5-handoff.md, and build milestone 5a from SPEC.md as the handoff says. I have approved spec 0.13; my answers are in docs/checkins/M5-spec-review-answers.md.
Run independent tasks in separate worktrees. At the end, run the verifier agent and fix what it finds without editing its tests. Then write docs/checkins/M5.md and stop.
Ask me before every push.
```

## 1. Scope

Milestone 5a only. 5b (`migrate`, scenario 7, `status`, the demo of nine scenarios, the README) starts after the owner has answered the check-in of 5a. The check-in goes into `docs/checkins/M5.md`, the name the owner gave.

The criteria are in `SPEC.md`, "Milestones and acceptance criteria", 5a. Copy them from there into the check-in, not from here.

Read before building: `CLAUDE.md`; `SPEC.md`; ADR-0005 to 0007, 0009 and 0011 to 0014; `docs/checkins/M4.md`; `M5-spec-review.md` and its answers.

## 2. Settle these first, on the running stack

They were read in documentation or source and never run. Use a stack that a test starts, and record the results in an ADR. If one of the first two is not so, a criterion cannot be met as written: stop and ask the owner.

1. With `decimal.handling.mode=string`, Debezium 3.8.0 sends an amount as text such as `100.00` while the column is `numeric(20,2)`, and whole numbers again once it is `bigint`, without a restart.
2. Both `ALTER TABLE` statements work as `ledger_owner`, and the rewrite puts no event on the lines topic.
3. How long the checkpoint takes to reach bronze through a writer without the lines topic. The spec gives scenario 6 a timeout of 15 seconds, which is an estimate. The run names the incomplete transaction only if the checkpoint's own marker has arrived by then.

## 3. Order and worktrees

1. **First, alone: the rule for a reused transaction id.** It changes what every run reads. Merge it before the others start.
2. **Then in parallel, a worktree each:** scenario 6; `change-type` and `restore-type` with scenario 8; `delete-line` with scenario 9.
3. **Last:** ADRs (the next number is 0016), study notes, the full suite, the verifier, the check-in.

- The two fault tasks both change `source/seeder/faults.py`, `lake/stack.py` and `tests/scenarios/faults.py`. Merge one, then bring the other up to date before it merges.
- A worktree merges only when it is green.
- A new worktree has no `.env` and no DuckDB extensions; both are ignored by git. See section 5.

## 4. What the code looks like where 5a touches it

**Reused transaction id**

- `lake/applier/assembly.py`: `assemble` groups events by `source_tx_id` alone. Bronze with an older transaction of the same id gives "more distinct events than the marker counts", a `ValueError` in every run.
- `lake/applier/bronze_reader.py`: `pending_rows` reads only the END markers above the cursor. The rule also needs those at or below it that have one of the ids it takes. `events_of` feeds `resolve` and selects by id alone.
- `lake/audit/reproduce.py`, `_events`, and `lake/audit/incident.py`, `transaction_query`, build the report's queries, also by id alone. `resolve` without `--yes` prints the result of `transaction_query` through `lake/cli.py`. The queries may hold no double quote, no `$` and no backtick.
- `tests/integration/test_quarantine.py` shows how a test writes bronze rows and a marker of its own (`fill_bronze`).

**Scenario 6**

- `BronzeWriter` in `lake/bronze/writer.py` takes `topics`. Add no switch to the writer: this was decided.
- The reduced writer has to run beside `ledgerlake run`, because the run's checkpoint must arrive through it. Stop the container first and start it again in a `finally`, as `test_02_writer_killed.py` and `lake/demo.py` do. A test that left the stack without a writer once failed twelve others in CI.
- Start it only after a full writer has committed. Otherwise its snapshot lacks the lines offset, and the full writer refuses to start.
- The run exits with 1 and leaves no record (`CheckpointNotCaptured`). That behaviour exists; the scenario proves it on the real pipeline.

**Scenario 8**

- C5 and its report exist. New are the faults, the Debezium setting in `infra/debezium/application.properties`, and the scenario.
- `inject` in `source/seeder/faults.py` opens and funds the two merchants. Do that before the type changes: the funding touches platform accounts, which would be degraded for good.
- Put the type back in a `finally`. Every later run on that stack is blocked otherwise.
- S1 needs no change: `lake/audit/views/quarantined_lines.sql` casts `100.00` to 100. This was run in DuckDB 2.0.1.

**Scenario 9**

- C4, `resolve` and the arithmetic of a deleted line exist and have tests on a written bronze. New are the fault and the scenario on the real pipeline.
- Write the entry and the delete as two functions. The test has to put a run between them for the case "an earlier run had published the line".
- `quarantined_entries` in `tests/scenarios/faults.py` takes every `fault:` entry for quarantined. The entry of `delete-line` is published, and only its delete is in quarantine. `assert_silver_is_the_source_without` knows no line that silver has and the source lacks. Both need to learn this, or the tests that share the stack fail.
- `silver_is_the_source` in `lake/demo.py` has the same gap. It belongs to 5b, because the demo plays scenario 9 only then.

Scenarios that put something into quarantine run on `fault_stack`, the others on `lake_stack`.

## 5. Running the tests

- `uv run ledgerlake dev lint`, and `uv run ledgerlake dev test --fast`, which needs Docker for one Postgres.
- Run the stack tests in parallel parts, each with its own `LEDGERLAKE_TEST_SHARD`, at most four at once.
- In a fresh clone or worktree, install the DuckDB extensions once before starting the parts, so that they do not install at the same time: `uv run python -c "from lake.duckdb_extensions import install_and_verify; install_and_verify()"`.
- Other projects' containers run on this machine. Touch none of them.

## 6. The end

1. Run the verifier agent (`.claude/agents/verifier.md` has its evidence row for 5a). Tell it again that no request may leave this machine, and that it must not call DuckDB functions whose I/O it does not know.
2. Fix what it finds without editing its tests in `tests/verification/`. Commit those unchanged, in a commit of their own. Repeat until it signs off.
3. Merge to local `main`. Ask the owner before every push.
4. Write `docs/checkins/M5.md` from `TEMPLATE.md`, for 5a, and stop. Do not start 5b.
