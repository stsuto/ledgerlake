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

- **A. Refuse what is not a SELECT.** With our own reading of SQL, there is always one more way to write. DuckDB's parser can say what a statement is.
- **B. Attach the catalog read-only.**
- **C. Both.**

**A badge for each job.** GitHub has one badge for a workflow, not for a job.

- **A. Three workflow files.** `test` would no longer wait for `lint`, and the setup is written three times.
- **B. shields.io, which reads the result of one named check run.** The badge then depends on a third party.

**The GIF**

- **A. Record a terminal by hand.** Nobody can make the same one again.
- **B. A tool such as VHS.** It types into a Linux shell; the quickstart is for PowerShell. One more program to install.
- **C. A script that records the demo's output with its times, and draws it.**

## 3. Decision

**C, B, C, B and C.**

- `lake/demo.py` has one function per scenario. `command()` runs `python -m lake.cli` and prints `> uv run ledgerlake ...` above the output. Three steps have no command, and the demo names them in words: waiting until everything is in bronze, stopping the writer at its crash point, and starting it again.
- What it checks in scenario 5 are the numbers that the two commands printed. The first version compared numbers that it read for itself. The verifier broke time travel in `query`, and the demo showed the same table twice and said that all was well.
- `expect()` prints `ok:` and the fact, or raises `DemoStopped`. The command then exits with 1.
- The demo waits for change capture in the way a run does: it writes a checkpoint and waits until that is in bronze. No step sleeps for a fixed time.
- Scenario 5 compares the balances of an earlier snapshot with the ones in that run's checkpoint row in Postgres. That is what the source said then, and nobody has to remember it.
- **`ledgerlake query` attaches the catalog with `READ_ONLY`, runs one `SELECT` and nothing else, and lets it call only the table functions in `READING_FUNCTIONS`.** The verifier needed both additions. It wrote through a second attachment, made by the same command: `ATTACH ...; UPDATE ...`. Then it moved `main` from inside a `SELECT`, with `iceberg_rewrite_data_files`, which DuckDB 2.0.1 runs on a read-only attachment too. The list names what may be called and not what may not, so a function that nobody thought of is refused. Before all of this, DuckDB 2.0.1 ran `UPDATE silver.accounts ...` through the catalog and moved `main`, with no run and no audit. `lake/query.py` had that gap since milestone 2.
- `python -m lake.query` stays, because the commands in the incident reports use it. Both call the same function.
- `ledgerlake` always writes UTF-8. On Windows, a redirected output has the ANSI code page, which has no table borders, and `resolve` failed on its first redirected run.
- `docs/demo/record.py` records `docs/demo/demo.txt` and draws the GIF from it. The text is committed next to the GIF, so that a reader can see what was left out.

## 4. Consequences

- The demo leaves the stack running and its data in it. `dev down` removes both.
- It can be played again on the same stack, and each time puts two more source transactions into quarantine. On a stack with a blocked source transaction it stops at its first run and says what to do.
- A query can no longer write a file with `COPY`, and cannot use a table function that is not on the list, such as `read_csv`. (A file name after `FROM` still reads a local file.) Redirecting the output writes a file; a harmless function can be added to the list.
- This protects the command and not the catalog, which has no authentication: any other program on this machine can write to it.
- Each time the demo is played, the topics and bronze grow four-fold, because scenario 1 sends everything again, twice. After about five times it takes too long to be useful; `dev down` starts afresh.
- Harder: what the demo expects is written a second time, beside the tests. The tests look closer; they compare rows and not only keys.
- Harder: the GIF does not change by itself when the output does. It has to be recorded again.

## 5. How to break it

| Change | Test that fails |
| --- | --- |
| Attach the catalog without `READ_ONLY` | `tests/integration/test_end_to_end.py`: `test_the_attached_catalog_is_read_only` |
| Run more than one statement | `tests/verification/test_m4_query_cannot_write.py` |
| Let a query call any table function | `tests/unit/test_query.py`, `tests/verification/test_m4_second_pass_a_select_that_writes.py` |
| Go on when a command exits with another code than expected | `tests/integration/test_demo.py`: `test_the_demo_stops_when_something_is_not_as_expected` |
| Go on when a comparison fails | `tests/verification/test_m4_the_demo_stops_at_a_difference.py` |
| Check other numbers than those on the screen in scenario 5 | `tests/verification/test_m4_the_demo_looks_at_the_past_it_shows.py` |
| Send more than 100,000 messages again without waiting | `tests/integration/test_bronze_writer.py`: `test_a_long_topic_can_be_sent_again` |
| Leave a scenario out | `test_the_demo_plays_the_five_scenarios` |
| Read the lines of now and not of the snapshot | `tests/scenarios/test_05_query_the_past.py` |
| Name a file, a test or a command in the README that does not exist | `tests/unit/test_docs.py` |

## 6. Interview questions

1. **How do I know that the demo is not staged?** Every step is a command that you can type. After each scenario it compares Postgres with the lake, and it exits with 1 if they do not agree.
2. **How does a time-travel query work?** An Iceberg table keeps a list of snapshots, and each names its data files. Files are not changed after they are written. A query at an older snapshot reads the older list.
3. **How do you know which snapshot belongs to which run?** The run record in `ops.audit_runs` has the three snapshot ids. It is also the only place that says which snapshots of the three tables belong together.
4. **Why can a person not fix a row with `ledgerlake query`?** Silver changes only through a run that passed the audit. A change by hand would differ from the source, and S1 or S2 would block every later run.
