# ADR-0013: the incident report of a blocked run

Date: 2026-12-29. Status: accepted for milestone 3b; the owner reviews it with the M3b check-in.

## 1. Context

A run that a check blocks leaves a person with a question: is the data wrong, or the pipeline, and what do I do? The spec says what the report must contain. It leaves open how the failure can be seen again after the run has ended, how an offending row leads to the source transaction that brought it, and how the report decides whether `resolve` helps.

## 2. Options

**How a failure is reproduced**

- **A. Print a short query written for the report.** Easy to read. It is a second version of the check, and nothing keeps the two the same.
- **B. A command that runs the check again** (`ledgerlake check <run id>`). Short, but it hides the SQL, and it is one more command to build and explain.
- **C. The check's own SQL file, with its inputs written in front of it.** Long, and exactly what the gate ran.

**How an offending row leads to its source transactions**

- **A. A column with the transaction id in silver.** Simple to join. It changes the data model for the sake of a report, and an account row has had many transactions.
- **B. Look the row's keys up in the change events of the run**, which are in memory when the check fails.

**What the report says about `resolve`**

- **A. List every source transaction found, for every failed check.** The person finds out by trying which failures it clears. A wrong try is for good.
- **B. Decide for each check, and give commands only where they help.**

## 3. Decision

**C, B and B.**

- `lake/audit/reproduce.py` builds the query. Each name that the check reads becomes a `WITH` entry: the silver tables with `AT (VERSION => <snapshot>)`, which works for a snapshot that is only on a branch (ADR-0001, question 7), the changes and the checkpoint from bronze, the quarantine from its own table. Only the inputs that a check mentions are written, and those that they mention themselves.
- **The query is one argument between double quotes, in PowerShell 5.1 and in bash.** So it has no double quote, no `$` and no backtick, and the comments of the SQL file are left out.
- **C5 runs in Postgres**, so its query goes to `psql` in the container of the source database, as `ledger_run`. `information_schema` shows a role only what it may read, so another role could see another result.
- `lake/audit/findings.py` maps rows to source transactions and applies the table in the spec. `resolve` keeps a source transaction of this run out of silver, so a row that an earlier run published cannot be cleared.
- **C4 cannot be cleared if S1 could not account for the change afterwards**: a truncate, a journal entry that was deleted without all of its lines, and a journal entry with another currency. S1 takes the quarantined lines off the source's numbers by their row images, and none of the three changes shows there (ADR-0012). Resolved, the transaction would block every later run on S1.
- **Why I8 cannot be resolved, and nothing next to it.** The source enforces its primary keys, so the second copy was made by the pipeline. A copy of an entry also fails I3, a copy of a reversal I4. To resolve those would put a sound transaction into quarantine and hide the fault.
- **Why S1 and S2 alone cannot be resolved.** They ask if silver holds what the source holds. If no C or I check fails, the data is sound and the pipeline lost or changed something. No source transaction is wrong, so there is none to take out. Next to a failure that can be cleared they are usually its consequence. The report says so, and what it means if they still fail alone.
- **For I3, I4 and I5 not every named transaction is wrong.** One of two entries with the same key may stay, and an overdrawn account names every transaction with a line on it. The report says that one is enough. It puts the source transaction that most failed checks lead to first.
- `lake/audit/incident.py` builds the content of the JSON file, and `incident_text.py` makes the Markdown from that content alone. The text cannot say something that the JSON does not have.
- **The report is written before the run record.** If the run dies in between, there is a report without a record, and the next run is blocked again and writes its own. The other way round, a run could be recorded as blocked with nothing that says why.

**How it is tested.** `tests/integration/test_incident_queries.py` runs `ledgerlake run`'s own code on lakes where every check fails, takes each query out of the JSON file, runs it with DuckDB through the catalog, and compares the rows with those that the gate found. One command is run as it is printed, in the shell of the machine.

## 4. Consequences

- The gate and the query read the same data on two ways, PyIceberg and DuckDB's Iceberg extension. A report whose query finds nothing would itself be a finding.
- The query finds the numbers of the checkpoint in the captured row in bronze. The run used the ones that it read in Postgres. They differ only if the row was changed on its way.
- The earlier runs whose quarantine counts are found by their cursor, which is not higher than the one that this run started from. A list of their ids would grow with every run, and a command line has a limit of 32,767 characters on Windows.
- Harder: DuckDB 2.0.1 cannot read the empty snapshot that `init` makes. The run has to tell the report which silver tables are empty (`tables_without_rows`), and the query then uses an empty SELECT for them.
- Harder: the query for S2 is about 80 lines long. That is the price of option C. The report keeps the queries at its end.
- Harder: the query for I7 names each source transaction that the run itself rejected. With thousands of them it would be too long to paste.
- **Whether an entry still has lines is asked in Postgres** (`entries_with_lines` in `lake/applier/checkpoint.py`), when C4 has failed. Two earlier versions worked it out from what the lake knows, and the verifier found a wrong answer in both: first with one of three lines left, then with lines that were only in quarantine. After a wrong "yes", S1 blocks every later run, and `resolve` cannot be taken back. The answer is of a moment after the checkpoint; a change in between is in the next run's checkpoint too.
- A value from the source is shown as it is, but cut at 100 characters and with its markup escaped. Whoever may write to the source chooses that text, and it must not look like a part of the report.
- A resolved transaction is named by its id. The report is about one run; an old report must not be used later. `resolve` refuses an id that is not waiting.

## 5. How to break it

Each of these was tried, and the named tests failed. Tests without a path are in `tests/unit/test_incident.py`; "queries" is `tests/integration/test_incident_queries.py`.

| Change | Test that fails |
| --- | --- |
| C4: offer `resolve` for a truncate | `test_c4_can_be_cleared_unless_it_is_a_truncate` and two more |
| C4: offer it for a deleted entry whose lines stay, or for a changed currency | `test_c4_cannot_be_cleared_if_s1_could_not_account_for_the_change`, one case each |
| C4: do not ask Postgres which entries still have lines | `tests/integration/test_quarantine.py`: `test_the_report_knows_whether_a_deleted_entry_still_has_lines_in_the_source` |
| Show the row images instead of single fields | `tests/scenarios/test_03_unbalanced_entry.py` |
| I8: let the other checks be cleared next to it | `test_nothing_can_be_cleared_when_a_row_was_applied_twice` |
| S1, S2: offer `resolve` when they fail alone, or next to a failure that cannot be cleared | `test_s1_and_s2_can_be_cleared_only_with_a_check_that_can` |
| Ignore the rows that an earlier run published | `test_a_check_with_rows_of_this_run_and_of_an_earlier_one_can_be_cleared_in_part` |
| I1: name only who inserted the entry, and not who added a line | `test_a_failure_of_the_data_names_its_source_transactions_in_commit_order`, case `I1` |
| Sort by transaction id and not by commit order | the same test, cases `I1`, `I3` and `I5` |
| I6: name every entry that fails I1 | `test_i6_names_the_transactions_of_the_unbalanced_entries_in_its_currency` |
| I5: look only at lines and not at account updates | `test_i5_names_an_account_update_without_an_entry` |
| I3, I4: do not say that one entry may stay | `test_one_of_two_entries_that_exclude_each_other_may_stay` |
| Leave the suspects in commit order | `test_the_source_transaction_that_most_checks_lead_to_comes_first` |
| Cut a long table without saying so | `test_the_text_leaves_out_a_part_of_a_long_list_and_says_so` |
| Put a value into the table as it is | `test_a_value_from_the_data_cannot_break_the_table` |
| Write CRLF, or into a fixed folder | `test_the_files_are_utf_8_with_lf_in_a_folder_that_is_created` |
| Keep the comments of the SQL files | `tests/unit/test_reproduce.py`: `test_a_query_fits_between_double_quotes_in_powershell_and_in_bash` |
| Read `main` and not the snapshots of the run | queries: `test_the_query_in_the_report_returns_the_offending_rows`, every check |
| Count an event that was sent twice as two | queries: the same test, case `I7`, and `test_the_query_for_c4_returns_the_illegal_changes` |
| Count a checkpoint that was sent twice as two | queries: the same test, cases `S1` and `S2` |
| Choose the changes by their own LSN and not by the END marker | queries: `test_the_changes_are_the_ones_that_the_run_applied` |
| Keep the rejected transactions among the changes | the same test |
| Leave out the quarantine of this run, or of the earlier ones | queries: `test_the_queries_account_for_the_quarantine_of_this_run_and_of_earlier_ones` |
| Read a silver table that never had a row | queries: `test_a_query_works_when_a_table_never_had_a_row` |

## 6. Interview questions

1. **The branches are dropped when the next run starts. How can the query still work?** It reads snapshots by id. Dropping a branch removes a name, not the snapshot. Only expiring snapshots would remove it, and the MVP does not do that.
2. **Why is the query so long?** It is the check itself and not a retelling of it. If the two were written separately, the report could show something other than what blocked the run.
3. **S1 failed and nothing else did. Which transaction do I resolve?** None. The data is sound, and silver does not have what the source has. Look at Debezium, the bronze writer and the replication slot.
4. **Two entries have the same business key. Why not resolve both?** One of them is right. Resolving both takes a good entry out of silver, and nothing brings it back.
5. **What if the run dies while it writes the report?** Nothing was published and nothing is recorded. The next run finds the same failure and writes a new report under its own id.
