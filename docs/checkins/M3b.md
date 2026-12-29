# M3b: the audit gate

Commit: `5141eb4`. Date: 2026-12-29. Verifier: signed off at `548f8e9`, on its third pass. It has not seen the three commits after that: its own last test file, one small fix (`a6009b4`, the last row of the table in section 3), and a repair of one of my tests (`5141eb4`).

All fifteen checks run. A source transaction with a broken row goes to quarantine and the rest is published. A failed check blocks the run, writes an incident report, and `ledgerlake resolve` clears what a person decides to clear. There are 968 tests, and all pass on this machine; section 5 says how the last run went. All of them pass on Linux too, in CI at `ffbe5a2` ([run 52496971579](https://github.com/stsuto/ledgerlake/actions/runs/52496971579)), which ran after this note was first written.

## 1. Not done, shortcuts and known gaps

What can still go wrong:

- **`resolve` cannot be taken back, and it accepts any waiting transaction, a sound one too.** It refuses an id that is not waiting. A mistyped id that is waiting is accepted, and you see what it held only after it is written. The verifier did this by accident and degraded two platform accounts. Question 2.
- **A degraded account is no longer compared with the source.** The spec accepts this. A wrong entry on `BANK_CASH` or `PROCESSOR_RECEIVABLE` takes the busiest account of a currency out of S2 and I5 for good. S1 and I7 still cover it.
- **One rejected transaction takes its followers with it.** If the opening of a merchant's account is quarantined, every later entry of that merchant fails C3 and is quarantined too. The runs publish and exit 0. The output and the run record name them.
- **Some illegal changes have no way out but `dev down`.** `resolve` cannot clear a truncate, a journal entry deleted without all of its lines, or one whose currency changed. It takes a superuser with the triggers off to make one.
- **Two answers of the incident report about `resolve` can still be wrong.** Both need a superuser who changes the currency of a published or quarantined entry, and nothing wrong is published in either case. In one, the report says no and `resolve` would work. In the other, an entry whose currency change was resolved gets new lines later: the report says yes, and S1 then blocks every run until `dev down`.
- **A new entry type or a new value in a new account column needs a code change.** The source allows any entry type in capitals, the lake only the four of the spec: another one is quarantined on C1. Filling a new nullable column on `accounts` passes C5 and then blocks on C4, because an account update may change only the three counters.

Weaker than it could be:

- **The incident report is the largest part of the milestone,** about 870 lines of Python in four files. You need to be able to explain it. `findings.py` holds the rules and matters most; `incident_text.py` is only layout.
- **The run is one function of about 125 lines** (`_apply` in `lake/applier/run.py`). It reads from top to bottom in the order of the spec.
- **The queries in a report are long,** up to 80 lines for S2, because each is the check itself with its inputs in front.
- **A run that is blocked for another reason than a check writes no report:** a lost lock, a rejected publish, a snapshot-read event. The run record has the reason.
- **Only one command of a report has been run in bash,** in Git Bash on Windows. A test runs one on Linux too, in CI.
- **The stack tests need two stacks,** about 2.5 GiB, because a quarantine cannot be undone and most tests compare silver with the source row for row. The stack job in CI took 11.5 minutes; its limit is 30.
- **`dev down` leaves images behind,** as before: one of the bronze writer for each version of `lake/` and `source/`.
- **CLAUDE.md and KICKOFF.md still describe the state before this milestone.** I left them for your answer.

No TODO is in the code.

## 2. Acceptance criteria

| Criterion (copied from SPEC.md) | Met? | Test that proves it |
| --- | --- | --- |
| all fifteen checks have tests | Yes | C1, C2: `tests/unit/test_contracts.py`. C3: `test_validate.py`. C4: `test_changes_check.py`. C5: `tests/source/test_checkpoint.py`. I1 to I8, S1, S2: `tests/unit/test_audit_checks.py` and `test_quarantine_accounting.py`. The verifier made 43 changes, at least one per check, and each failed a test |
| quarantine, `resolve` and the incident report work, and the report says which failures `resolve` can clear | Yes, after two fixes | `tests/integration/test_quarantine.py`, `test_incident_queries.py`, `test_missing_counters.py`, `tests/unit/test_incident.py`; the verifier's `test_m3b_the_report_keeps_its_promise.py`, `test_m3b_resolve_races_a_run.py` and its files of the second and third pass |
| the run after a quarantine publishes, with S1 and S2 accounting for the quarantined set | Yes | The last parts of scenarios 3 and 4; `test_quarantine.py`; the verifier's `test_m3b_quarantine_in_a_run_that_dies.py` and `test_m3b_quarantine_on_the_real_pipeline.py` |
| scenarios 1, 3 and 4 pass | Yes | `tests/scenarios/test_01_delivered_twice.py`, `test_03_unbalanced_entry.py`, `test_04_malformed_row.py`, on the real pipeline |

## 3. Verifier's findings

First pass, at `80657f6`: **not signed off**. Three criteria met, one not. It ran the crash and race tests 20 times each without a failure. Second pass, at `b4f4b66`: **not signed off**, my fix was incomplete. Third pass, at `548f8e9`: signed off, with all four criteria met.

| Finding | Status |
| --- | --- |
| 1st pass: the report said that `resolve` can clear a C4 failure when it cannot: a journal entry deleted with two of its three lines. After `resolve`, S1 blocked every later run, and the second report blamed the pipeline | Fixed in `56c051e`, incompletely |
| 2nd pass: the same wrong yes, and a wrong no, when some lines of the entry were in quarantine | Fixed in `a962673`. Both of my first versions worked out from the lake which lines the source still has. The run now asks Postgres |
| 1st pass: text from the source reached the person as written: a value of 600 characters, or a business key with a line break that looks like part of the message. 2nd pass: a backslash undid the escaping | Fixed in `56c051e` and `a962673`: cut at 100 characters, and markup is shown and not drawn |
| 1st pass: the report's command to look at a transaction cut the balances off | Fixed in `56c051e`: ids, amounts and old and new balances in columns of their own |
| 1st pass: `resolve` quarantines a sound transaction as well | Open. Question 2 |
| 1st pass: "Current state" in CLAUDE.md is one version behind | Open until you accept. Question 3 |
| 1st pass: each test stack leaves an image behind | Open, known since milestone 2 |
| 3rd pass: two wrong answers after a superuser changed an entry's currency | Open, see section 1 |
| 3rd pass: a wrong no for I5, when a counter update without an entry overdraws a merchant. `ledger_app` can do that | Fixed in `a6009b4`, after the sign-off. The verifier's own experiment for it passes now |

Its tests are committed unchanged, in three commits: `b4f4b66`, `548f8e9` and `84983dd`. Eight test files and one of helpers, 40 tests.

## 4. Decisions made

- [ADR-0011](../adr/0011-row-contracts-and-illegal-changes.md): the row contracts C1 to C3, and C4.
- [ADR-0012](../adr/0012-the-audit-gate-and-the-quarantined-set.md): the invariants, and how S1, S2 and I5 account for the quarantine.
- [ADR-0013](../adr/0013-incident-reports.md): the incident report.
- [ADR-0014](../adr/0014-quarantine-and-resolve.md): which quarantine counts, and `resolve`.
- `SPEC.md` is at version 0.9 (`1b512c2`, and two corrections after it: `git log SPEC.md`). No criterion changed. New:
  - **C4 runs before the row contracts and before anything is written.** Otherwise a delete could disappear into quarantine behind a malformed row of the same transaction. A run blocked on C4 therefore reports C4 alone.
  - **A table of what `resolve` can clear.** If I8 fails, nothing can be: the pipeline applied a row twice.
  - **What `resolve` refuses:** an id that is not waiting, while a run is active, while a publish is unfinished.
  - **S2 still fails a degraded account that silver lacks altogether,** unless its opening is in quarantine. Without this, a lost account opening would only have shown as a quarantine.
  - **The command `dev fault`,** so that you can break something by hand. The demo will use the same functions.
- Pydantic 2.14.4 is a direct dependency now. It was in the lock file already, through PyIceberg.

Three agents built the contracts, the invariants and the report, each in a worktree of its own. I built quarantine, `resolve` and the scenarios, and merged the three.

## 5. Changes to existing tests

None was deleted or skipped. The verifier compared them all and judged none weaker.

The last full run, at `a6009b4`, had two failures out of 968. Scenario 3 failed because my new test searched a printed row for the text `100`, and the id of a journal line happened to contain it. Scenario 4 failed as a consequence, because the entry of scenario 3 was not resolved. `5141eb4` compares the cells. It changes only that test. Scenarios 3 and 4 then passed ten times each, on two stacks.

- **More checks fail on the same fault:** `I1, S1, S2` is now `I1, I6, I7, S1, S2` in `test_run.py`.
- **The list of passed checks** in `test_run.py` and `test_end_to_end.py` has all eleven.
- **One test is stricter and has a new name:** `test_an_entry_that_is_unbalanced_in_the_source_too_fails_i1_and_i6_only`.
- **Two messages** in `test_silver_rows.py` have the wording of Pydantic. The values and the refusals are the same. Its sample rows moved to `tests/fixtures/images.py`.
- **Helpers moved:** `ledgerlake()` to `tests/integration/pipeline.py`. The environment of the shared stack is now set in `tests/conftest.py`, so that a second stack does not replace it.

## 6. Try it yourself

Break an entry, read the report, reproduce the failure and clear it. From the repository folder, in PowerShell, with Docker Desktop running. About five minutes.

```powershell
uv run ledgerlake dev up
uv run ledgerlake dev seed --seed 1 --operations 20
uv run ledgerlake run
uv run ledgerlake dev fault unbalanced
uv run ledgerlake run
```

The last run says `blocked`, `failed checks: I1, I6`, and names an incident report under `reports/incidents/`. Open the `.md` file. It starts with what to do. Near its end, under "I1 again", is a command that starts with `uv run python -m lake.query`. Copy all of it into PowerShell: it shows the entry with debits 100 and credits 90.

Then copy the `resolve` command from the top of the report, put a reason in it, and run again:

```powershell
uv run ledgerlake run
uv run ledgerlake dev fault missing-account
uv run ledgerlake run
```

The first of these publishes and says `quarantined source transaction ... (resolve)`. The last one publishes too, without your help, and says `(C3)`: `account -1 does not exist`. `uv run ledgerlake dev down` removes everything.

## 7. Be ready to explain

1. **Why does one bad entry block everything, and another only goes to quarantine?** A row that breaks its contract is wrong by itself, so its transaction can be set aside. An entry that breaks a ledger rule could mean anything, a fault of the pipeline included, so a person decides. `validate` in `lake/applier/validate.py`, `block_on_checks` in `lake/applier/run.py`.
2. **After a quarantine, silver and the source differ for ever. How can S1 still find a loss?** It expects the checkpoint's totals less exactly the quarantined lines, and only those of runs that completed. `lake/audit/checks/S1.sql`, `lake/audit/views/quarantined_lines.sql`.
3. **Two checks look at balances. Why both?** S2 says that an account is wrong. I7 looks at one source transaction at a time and says which one did it, which is what `resolve` needs. `lake/audit/checks/I7.sql` and `S2.sql`.

## 8. Questions for you

1. **May I push `main`, so that CI runs on Linux?** Answered on 2026-12-29: yes. Pushed, and CI is green.
2. **Should `resolve` show what a transaction holds and ask before it writes?** Suggested answer: yes, as a small change at the start of milestone 4: without `--yes` it only shows the transaction. It would have stopped the verifier's mistake.
3. **May I update "Current state" in CLAUDE.md and the status in KICKOFF.md when you accept this check-in?** Suggested answer: yes, as before.
