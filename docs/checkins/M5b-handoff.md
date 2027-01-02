# M5b: handoff to the session that builds milestone 5b

Written on 2027-01-02. Nothing of milestone 5b is built. 5a is done and accepted (`M5.md`, `M5-answers.md`), and the spec is at version 0.14. The owner starts the session by pasting this:

```text
Read CLAUDE.md and docs/checkins/M5b-handoff.md, and build milestone 5b from SPEC.md as the handoff says. Check-in M5 is accepted; my answers are in docs/checkins/M5-answers.md.
Run independent tasks in separate worktrees. At the end, run the verifier agent and fix what it finds without editing its tests. Then write docs/checkins/M5b.md and stop.
Ask me before every push.
```

## 1. Scope

Milestone 5b only: `migrate` with scenario 7, `status`, the demo of nine scenarios, the README. It is the last milestone of the spec. The criteria are in `SPEC.md`, "Milestones and acceptance criteria", 5b. Copy them from there into the check-in, not from here. The check-in goes into `docs/checkins/M5b.md`, because `M5.md` is that of 5a.

Read before building: `CLAUDE.md`; `SPEC.md`, above all "`ledgerlake migrate`" and "Watching the lake"; ADR-0008 to 0011, 0013, 0015 and 0017; `M5.md` and its answers; `M5-spec-review.md` from F38 on.

## 2. First: CI of 5a

Look at [run 53292821627](https://github.com/stsuto/ledgerlake/actions/runs/53292821627), and at any later run on `main`. If the stack job failed, that comes before everything else. If it took close to 45 minutes, the owner wants it split; `M5-answers.md` says what that touches. 5b adds at least one scenario and a longer demo to it.

## 3. Settle these first, on the running stack

They follow from the spec or the code and have not been run. Use a stack that a test starts, and record the results in an ADR. If one of the first two is not so, a criterion cannot be met as written: stop and ask the owner.

1. Adding a column with PyIceberg 0.12.0 through Lakekeeper makes one commit and leaves `main` on the same snapshot.
2. A scan of a snapshot from before the change still works, in PyIceberg (`lake/audit/gate.py` scans by snapshot id) and in DuckDB (`AT (VERSION => ...)`, which the incident reports and scenario 5 use). What does each of them return for the new column?
3. An append to a branch works after the change, with lines that have a memo and with lines that have none.
4. Debezium sends `memo` in the row images after `ALTER TABLE ... ADD COLUMN`, without a restart.

## 4. Order and worktrees

1. **First, alone: the declared column.** The contract, C5, `init`, and what a run writes. Merge it before the others start.
2. **Then in parallel, a worktree each:** `migrate` with `new-column` and scenario 7; `status`.
3. **Last, in this order:** the demo of nine scenarios, the README, the recording, ADRs (the next number is 0018), study notes, the full suite, the verifier, the check-in.

## 5. What the code looks like where 5b touches it

**The declared column**

- **A plain new field breaks everything.** `parse` in `lake/applier/contracts.py` calls a missing column C1. This was run: with `memo: str | None` in the model and no such column in the source, the answer is `C1 memo is missing`. Every line would go to quarantine. Only a column that is declared as added later may be missing.
- **A value can get lost without a word.** `arrow_table` in `lake/tables.py` leaves out a key that the schema does not have. This was run too. The spec wants the run to say that it left the column out, so something has to compare the source's columns with silver's. C5 reads the source's in the checkpoint.
- `lake/applier/branches.py` and `lake/setup.py` both use the constant `SILVER_LINES`. After this milestone they mean different things: `init` creates the table without the column, and a run writes the columns that the table has.
- `C5.sql` knows two cases, declared and unknown. The third one is new: declared as added later. Such a column may be missing, and if it is there, its type must match and it must be nullable.
- `_no_rows` in `lake/audit/reproduce.py` builds the columns of an empty table from the same constants.
- Existing tests use `memo` as the example of a column that nobody declared: `test_checkpoint.py`, `test_contracts.py`, `test_silver_rows.py` and `test_validate.py`. Once it is declared, they say something else. Give them another name, and say so in the check-in.

**`migrate` and scenario 7**

- `resolve` in `lake/applier/resolve.py` is the pattern: take `run_lock`, and refuse while `unfinished_publishes` returns something.
- **`new-column` cannot be taken back.** From then on the source of that stack has the column. `source_rows` in `tests/integration/pipeline.py` reads `SELECT *`, so every test on that stack that compares silver with the source sees it, and before `migrate` it finds a difference. Decide early where scenario 7 runs: on a stack of its own, or last on one of the two, with helpers that know the column. A third stack costs memory and a minute.
- The first criterion asks for the same snapshot and the same rows on `main`. Compare snapshot ids sorted: the catalog does not list them in a fixed order.

**`status`**

- The run records have `checkpoint_committed_at` and `checkpoint_id`. They do not have the line count: that is in `source_checkpoints` in Postgres. `balances_at_checkpoint` in `lake/demo.py` shows how to read a checkpoint as `ledger_run`.
- It takes no lock, so it must not use `run_lock`.
- Three exit codes: 0, 1 for old data or no complete run, 2 if Postgres or the catalog cannot be reached. A blocked run does not change the code.
- The row-count warning is the first part to drop if the milestone grows. The owner said so.

**The demo**

- `lake/demo.py` plays 1 to 5 in `play`. `silver_is_the_source` counts a quarantined delete already, since 5a.
- Scenario 6 needs a writer with four topics beside the run. The one in `tests/scenarios/test_06_out_of_order.py` shows how: only after a full writer has committed, and the container starts again in a `finally`.
- Scenario 8 has to put the type back in a `finally`. Every later run on that stack is blocked otherwise.
- The demo can be played twice on one stack. The second time silver has the column already, and it has to say so and check the rest.
- Measure the time of all nine for the check-in. Above five minutes the owner decides what to leave out. On the owner's machine the test of the five took between two and a half and five minutes, depending on what ran beside it.
- "Five" is written in `cli.py` (the help of `dev demo`), in `tests/integration/test_demo.py`, in the README and in note 13. The verifier's `test_m4_the_demo_looks_at_the_past_it_shows.py` plays the demo and expects it to stop in scenario 5, so the scenarios stay in order.
- The README also says that the other scenarios "come in the next milestone".

## 6. Running the tests

- `uv run ledgerlake dev lint`, and `uv run ledgerlake dev test --fast`.
- The stack tests run in parallel parts, each with its own `LEDGERLAKE_TEST_SHARD`, at most four at once. Put all tests that use `fault_stack` into one part, in the order of CI. In 5a, a fault of one scenario would have broken a later test on the same stack, and only that order shows it.
- Do not change a file in `lake/`, `source/` or `infra/` of a worktree while its stack tests run. The tag of the writer's image is a checksum of them.
- In a new worktree, install the DuckDB extensions once before the parts start: `uv run python -c "from lake.duckdb_extensions import install_and_verify; install_and_verify()"`. Worktrees go into `.worktrees/`.
- Other projects' containers run on this machine. Touch none of them.
- Write into "How to break it" only what was really tried, and what was seen.

## 7. The end

1. Run the verifier agent (`.claude/agents/verifier.md` has its evidence row for 5b). Tell it again that no request may leave this machine, and that it must not call DuckDB functions whose I/O it does not know.
2. Fix what it finds without editing its tests in `tests/verification/`. Commit those unchanged, in a commit of their own. Repeat until it signs off.
3. Merge to local `main`. Ask the owner before every push.
4. Write `docs/checkins/M5b.md` from `TEMPLATE.md` and stop.
