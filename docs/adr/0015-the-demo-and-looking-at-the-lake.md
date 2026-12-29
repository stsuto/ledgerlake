# ADR-0015: the demo, `ledgerlake query`, and how the README shows them

Date: 2026-12-29. Status: accepted for milestone 4; the owner reviews it with the M4 check-in.

## 1. Context

`dev demo` has to play five failure scenarios on a clean clone and print what happened. Each scenario has an automated test already. The spec leaves open how the demo relates to those tests, how it knows that a scenario went as expected, and what a person can do afterwards. It also asks for the command `ledgerlake query`, for a GIF, and for a badge for each CI job.

## 2. Options

**What the demo runs**

- **A. The functions behind the commands, in one process.** Faster, because Python starts once. The reader sees a story that they cannot repeat.
- **B. The scenario tests, with their output shown.** Nothing is written twice. A test prints nothing that explains it, and needs a stack of its own.
- **C. The commands themselves, each in a process of its own, printed as a person would type them.**

**How it knows that a scenario went well**

- **A. It does not. The tests prove the behaviour, the demo only shows it.** It would then print "nothing was lost" also on the day when something is.
- **B. It compares Postgres and the lake with the expected result after each scenario, and stops at the first difference.**

**What keeps `query` from writing**

- **A. Read the SQL and refuse what is not a SELECT.** SQL has many ways to write.
- **B. Attach the catalog read-only.**

**A badge for each job.** GitHub has one badge for a workflow, not for a job.

- **A. Three workflow files.** `test` would no longer wait for `lint`, and the setup is written three times.
- **B. shields.io, which reads the result of one named check run.** The badge then depends on a third party.

**The GIF**

- **A. Record a terminal by hand.** Nobody can make the same one again.
- **B. A tool such as VHS.** It types into a Linux shell; the quickstart is for PowerShell. One more program to install.
- **C. A script that records the demo's output with its times, and draws it.**

## 3. Decision

**C, B, B, B and C.**

- `lake/demo.py` has one function per scenario. `command()` runs `python -m lake.cli` and prints `> uv run ledgerlake ...` above the output. Two steps have no command, and the demo says so in words: stopping the writer at its crash point, and starting it again.
- `expect()` prints `ok:` and the fact, or raises `DemoStopped`. The command then exits with 1.
- The demo waits for change capture in the way a run does: it writes a checkpoint and waits until that is in bronze. No step sleeps for a fixed time.
- Scenario 5 compares the balances of an earlier snapshot with the ones in that run's checkpoint row in Postgres. That is what the source said then, and nobody has to remember it.
- **`ledgerlake query` attaches the catalog with `READ_ONLY`.** Before this, DuckDB 2.0.1 ran `UPDATE silver.accounts ...` through the catalog and moved `main`, with no run and no audit. `lake/query.py` had that gap since milestone 2.
- `python -m lake.query` stays, because the commands in the incident reports use it. Both call the same function.
- `ledgerlake` always writes UTF-8. On Windows, a redirected output has the ANSI code page, which has no table borders, and `resolve` failed on its first redirected run.
- `docs/demo/record.py` records `docs/demo/demo.txt` and draws the GIF from it. The text is committed next to the GIF, so that a reader can see what was left out.

## 4. Consequences

- The demo leaves the stack running and its data in it. `dev down` removes both.
- It can be played again on the same stack, and each time puts two more source transactions into quarantine. On a stack with a blocked source transaction it stops at its first run and says what to do.
- `READ_ONLY` protects against a mistake and not against intent: the catalog has no authentication, and anyone on this machine can attach it again without the option.
- Harder: what the demo expects is written a second time, beside the tests. The tests look closer; they compare rows and not only keys.
- Harder: the GIF does not change by itself when the output does. It has to be recorded again.

## 5. How to break it

| Change | Test that fails |
| --- | --- |
| Attach the catalog without `READ_ONLY` | `tests/integration/test_end_to_end.py`: `test_a_query_cannot_change_a_published_table`, all four statements |
| Go on after a scenario that did not go as expected | `tests/integration/test_demo.py`: `test_the_demo_stops_when_something_is_not_as_expected` |
| Leave a scenario out | `test_the_demo_plays_the_five_scenarios` |
| Read the lines of now and not of the snapshot | `tests/scenarios/test_05_query_the_past.py` |
| Name a file, a test or a command in the README that does not exist | `tests/unit/test_docs.py` |

## 6. Interview questions

1. **How do I know that the demo is not staged?** Every step is a command that you can type. After each scenario it compares Postgres with the lake, and it exits with 1 if they do not agree.
2. **How does a time-travel query work?** An Iceberg table keeps a list of snapshots, and each names its data files. Files are not changed after they are written. A query at an older snapshot reads the older list.
3. **How do you know which snapshot belongs to which run?** The run record in `ops.audit_runs` has the three snapshot ids. It is also the only place that says which snapshots of the three tables belong together.
4. **Why can a person not fix a row with `ledgerlake query`?** Silver changes only through a run that passed the audit. A change by hand would differ from the source, and S1 or S2 would block every later run.
