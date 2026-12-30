# M5: review of the proposed spec 0.13

Reviewed: the change `main..spec/milestone-5` at commit `935feab` (`SPEC.md` 0.13, proposed, and two rows of `.claude/agents/verifier.md`), against `CLAUDE.md`, `docs/checkins/M4.md` and `M4-answers.md`, ADR-0001, 0006, 0007, 0009 and 0015, and the code the change would touch: `lake/applier`, `lake/audit`, `lake/bronze`, `lake/tables.py`, `lake/setup.py`, `lake/demo.py`, `lake/cli.py`, `source/schema`, `source/seeder/faults.py`, `infra/debezium`. Date: 2026-12-30.

No container was started and nothing from this repository was sent anywhere. Three things were run locally, none with I/O: the installed PyIceberg 0.12.0 was read, two pure functions of `lake/bronze/writer.py` were called, and an in-memory DuckDB 2.0.1 cast four strings. "Confirmed" means confirmed in documentation or in installed source at the named version, not by running the stack. Findings are numbered from F36. The machine check, the known-issues list and a verifier definition are left out, as asked; section 4 reviews the verifier's two new rows.

## 1. Verdict

**Ready after the listed changes.** There is no blocker: nothing in the proposal publishes a wrong row or breaks a hard rule, and leaving expiry and compaction out is the right answer to the owner's second point. Seven places would make a builder guess or would send the verifier and the builder to different readings (F36 to F42); two of them are a mechanism that breaks in a state the tests will reach (F36) and an acceptance criterion with two readings (F38). All seven are text changes, and none of them needs the stack to decide.

The owner's six points, in short:

| # | Point | Settled by the proposal? |
| --- | --- | --- |
| 1 | Criteria, each provable by a test that fails without the behaviour | Mostly. One criterion passes with no code at all (F39), one has two readings (F38), and five things the text promises have no criterion (F36, F38, F42, F43) |
| 2 | Compaction and expiry against the hard rules | Yes: left out, no rule changes. I agree, and the tool claims behind it hold (section 3) |
| 3 | Freshness and row count: on failure, thresholds, "fifteen checks" | Yes for the place (outside the gate, the fifteen stay). The definitions have gaps (F38, F39) |
| 4 | The reused transaction id | Yes: fixed, first in 5a. I agree. The rule holds on paper (2.3); F43 is about its criterion |
| 5 | Split and order | Yes: 5a then 5b. I agree. The spec does not say in words that 5a comes first and that each has its own check-in (F42) |
| 6 | The demo and its time | Yes: all nine from 5b. The minute and a half rests on a timeout that the text never names (F37), and nothing here could measure it |

## 2. Findings

### 2.1 Should fix

#### F36. Should fix. A writer without one topic can leave bronze without that topic's offset, and the real writer then never starts again

**Section:** scenario 6; "CDC and bronze layer", the writer's rules; "Seeder", "Faults are injected upstream of bronze"; CLAUDE.md, "test faults are injected upstream, in Postgres or Kafka".

Scenario 6 replaces the writer "by one that does not read the lines topic". `BronzeWriter` has a `topics` argument already, and `starting_offsets` and `next_offsets` store only what the snapshot had plus the writer's own topics. Called as they are:

```text
writer without lines, table without stored offsets  ->  stores accounts, journal_entries, source_checkpoints, transaction
full writer afterwards  ->  "the table has rows, but its latest snapshot stores no offset for ledger.public.journal_lines/0"
```

That is the same permanent stop that M4 found for a compaction. It does not happen when a full writer has committed first (the lines offset is then carried, checked: 7 stays 7), which is the demo's case. It does happen in an integration test with a lake of its own, where the reduced writer makes the first commit, and on a stack whose full writer was stopped before its first batch.

Two more things are left to guess:

- **How the writer is told.** `main()` takes no option. A crash point is the precedent: a switch in the environment.
- **Which rule covers it.** The fault is neither in Postgres nor in Kafka. It changes how the writer runs, as scenario 2 does, and never what it writes. The owner asked that a touched rule be named; this one is touched in wording only, and the text should say so.

**Replacement (add to the writer's rules):** "For scenario 6 and its tests the writer can be started without some of its topics, by a switch in its environment, like a crash point. It still stores the offset of every topic of the stack in each commit: unchanged for a topic it does not read, zero on an empty table. Otherwise its snapshots would lack that offset, and the next full writer would refuse to start."

**Replacement (after "Faults are injected upstream of bronze, never into it."):** "Scenarios 2 and 6 change how the bronze writer runs, by a switch in its environment. They change nothing that it writes."

**Add to the criteria of 5a:** "a writer started without a topic on an empty table stores an offset for every topic, and a full writer started after it reads on; after scenario 6, no (topic, partition, offset) is in bronze twice and none is missing, on the lines topic too."

#### F37. Should fix. Scenario 6 has no timeout, and both the demo's time and the scenario's message depend on it

**Section:** scenario 6; "Failure scenarios", the paragraph on time; run step 2.

The scenario's run "exits non-zero after its checkpoint timeout". The default is 120 seconds, which alone is more than the "minute and a half" given for scenarios 6 to 9. The estimate therefore assumes a shorter value that the text does not name. That value is dead waiting time in every play: it cannot be made shorter by a faster machine.

It cannot be chosen freely either. `wait_for_checkpoint` names the first incomplete source transaction only once the checkpoint's own END marker is in bronze; until then the message is "its END marker has not arrived". The marker has to travel from Postgres through Debezium and one writer batch (up to two seconds) inside the timeout. With a value such as the 1 second that `test_end_to_end.py` uses for another case, the scenario's expected result "names the first incomplete source transaction" would hold or not by timing, which the test rules forbid.

**Replacement (scenario 6, "Injected by"):** "... while entries flow. The demo waits until the other four topics are in bronze, and then starts the run with `--checkpoint-timeout 15`; then the writer is started again as usual."

**Replacement (time):** "1 to 5 take about two minutes. 6 to 9 are expected to add about two, of which 15 seconds are the timeout of scenario 6. The times are measured at the 5b check-in; above five minutes for all nine, stop and ask."

I could not measure either number. 15 seconds is my estimate of a safe margin, not a finding; the 5a check-in should report how long the checkpoint took to arrive in 20 runs of the scenario.

#### F38. Should fix. The exit code of `status` has two readings, and three things it promises have no criterion

**Section:** "Watching the lake", first row; milestone 5b, fifth criterion.

- **Two readings.** The criterion says `status` "exits non-zero when the latest `complete` run is older than the limit or there is none, also when a later run was blocked, and exits zero otherwise". Read one way, blocked runs do not make old data fresh. Read the other way, a blocked run after a recent `complete` one is a third reason for a non-zero exit. The table supports only the first. A builder and the verifier can each pick one.
- **A blocked lake looks well.** Under the table, `status` names the blocked runs only when the age is exceeded. A run completes at 10:00, the next is blocked at 10:05, and at 10:10 `status` exits zero and says nothing about a lake in which every run will be blocked until somebody resolves.
- **Runs without a record.** A run that ends on `CheckpointNotCaptured`, `LedgerBusy` or `AnotherRunIsActive` writes no record (run step 2; scenario 6 is one). When capture is down, which is the likeliest reason for stale data, `status` finds no blocked run to name and must not read that as "nobody tried".
- **No criterion** for "writes nothing", for "takes no lock", or for what happens when Postgres or the catalog cannot be reached. Milestone 4 had the matching one for `resolve` without `--yes`.

**Replacement (table, last cell of the first row):** "`status` says so and exits with 1. The same if no run has completed."

**Add below the table:** "Whatever the age, `status` prints the state of the newest run record, and every run that was blocked since the latest `complete` one, with its reason. A run that ended without a record cannot be named: if the data is old and no run is recorded since, `status` says that a run may have failed before it wrote one, and names `ledgerlake run`. If it cannot reach Postgres or the catalog, it says which and exits with 2."

**Replacement (criterion):** "`status` exits with 1 when the checkpoint of the latest `complete` run is older than the limit or no run has completed, whether or not blocked runs follow it, and with 0 otherwise; in both cases it names the runs that were blocked since;" and a new one: "`status` writes nothing and waits for no lock: started while a run is active it answers, and afterwards no lake table has a new snapshot and Postgres no new row."

Whether a blocked newest run should also change the exit code is the owner's call (question 1).

#### F39. Should fix. The row count is not defined for four inputs, and one of its criteria passes without any code

**Section:** "Watching the lake", second row; milestone 5b, sixth and seventh criteria.

- **A negative number.** The measure is a difference of two `line_count`s. After scenario 9 the source has one line fewer, so a run that saw only the delete brings minus one. The text covers "brought none", not less than none.
- **The first run** has no `complete` run before it.
- **"The newest run"** can be read as the newest record, which may be `blocked` and, after C5, has no checkpoint at all.
- **A median of an even number** of runs is not a whole number, and "ten times the median" then depends on how it is rounded.
- **What it measures.** Nothing runs on a schedule, so the lines a run brings follow the time since the run before it, not the traffic. In the demo, a run after `dev seed` brings about a hundred lines and a run after a fault brings two to four: the warning fires on ordinary use. The text should say this, so that nobody reads the warning as more than it is.
- **A criterion that passes today.** "A run with an unusual number of lines, or after a long pause, still publishes" is true with no line of milestone 5 written, and "after a long pause" cannot be tested without waiting, because a run reads no clock. It does not meet the owner's first point.

**Replacement ("Measured as"):** "The lines of a `complete` run are the `line_count` of its checkpoint less that of the `complete` run before it, and less zero for the first. The latest `complete` run is compared with the median of the ten `complete` runs before it that brought more than zero lines; of an even number, the lower of the two middle values. `status` says nothing with fewer than three of those, or if the latest run brought zero lines or fewer: a delete in the source lowers the count."

**Add:** "Runs start when a person starts them, so the number follows the time between two runs as much as the traffic. It is a hint, and at the size of the demo it warns often."

**Replacement (seventh criterion):** drop it. "The gate runs fifteen checks" is held by the tests of milestone 3b, and F38 adds the criterion that `status` writes nothing.

If something has to be cut from 5b, this is the part I would cut first (question 5).

#### F40. Should fix. The spec does not say whether `init` creates a declared column, and scenario 7 on a clean clone depends on the answer

**Section:** "`ledgerlake migrate`"; "`ledgerlake init`"; scenario 7; milestone 5b, first and eighth criteria.

"The declaration is code", and `init` creates the silver tables from code (`lake/tables.py`, `lake/setup.py`). If `init` creates `journal_lines.memo` with the rest, `migrate` has nothing to do on any new stack: scenario 7 cannot show it on a clean clone, the first criterion has no test, and the sentence "What `migrate` does in scenario 7 can be seen only once on a stack" is wrong from the first play. For the scenario to work, every new lake has to start one `migrate` behind its own contract, for good. That is a product decision with a consequence (a person who follows the quickstart has a silver table without a column that the code declares), and the text leaves it to the builder.

The same paragraph has the proposal's one silent loss: when the source has the declared column and silver does not, the run drops the values, "no later run repairs that" and "no check reports it". The run knows both facts at that moment: C5 has just read the source's columns, and step 7 reads silver's. Saying so costs one line of output and no rule.

**Replacement (first bullet of `migrate`, add):** "`init` creates the silver tables without the columns that are declared as added later; only `migrate` adds them. A new lake therefore starts one `migrate` behind the contract, which is also what lets scenario 7 be played on a clean clone."

**Replacement (run step 7, add):** "If the source has a declared column that silver does not have, the run says so, names `ledgerlake migrate`, and goes on: the lines it publishes have NULL there for good."

**Add to the criteria of 5b:** "`init` on a new lake creates silver without the declared column; the run before `migrate` in scenario 7 says that it left `journal_lines.memo` out."

Whether the run should only say it, or refuse, is question 2.

#### F41. Should fix. Nothing says who writes the entry "while the type was changed", and on which accounts

**Section:** "Seeder", the changed-type fault; the fifth Debezium setting; milestone 5a, fifth criterion; scenario 8.

The criterion needs "an entry that was written while the type was changed". The fault only changes the type, and scenario 8 writes no entry. So the builder chooses the writer, and two choices go wrong:

- **`dev seed`.** Its entries touch the platform accounts. The entry goes to quarantine, and `BANK_CASH` or `FEE_REVENUE` is degraded for good, against the fault rule "so the platform accounts stay fully checked".
- **An amount with a fraction.** The source then holds what Postgres rounds it to when the type is put back, and the lake holds text.

What makes S1 account for the entry is also unsaid. `quarantined_lines.sql` reads the amount with `TRY_CAST(... AS HUGEINT)`. I ran that cast in DuckDB 2.0.1: `'100.00'` gives 100, and base64 text such as `'JxA='` gives NULL. So the proposal's fifth setting is right and needs no change to the view. But the criterion rests on a property of a cast that no sentence names, and the owner has to be able to explain it.

**Replacement (fault table):** "Changed column type | `ledger_owner` for the type, `ledger_app` for the entry | Changes `journal_lines.amount_minor` to `numeric(20,2)`, then writes a balanced entry between two fault merchants, with whole amounts. A second fault puts `bigint` back."

**Replacement (the `decimal.handling.mode` row, last sentences):** "... With `string` the amount arrives as text such as `100.00`. C2 rejects it, and S1 reads it as 100, because DuckDB's cast of text to an integer takes a decimal number. Encoded bytes would be read as nothing, S1 would fail in every later run, and `resolve` could not help."

**Replacement (scenario 8, expected result, end):** "Once the type is put back, the next run publishes. The entry that the fault wrote is in quarantine on C2, and S1 passes." The fifth criterion of 5a then becomes part of "scenario 8 passes" and can go. Question 3 asks whether the owner wants the demo to show this or to keep it in a test.

#### F42. Should fix. Milestone 5 has no criterion for its ADRs and study notes, none for the recording, and no stated order

**Section:** milestones 5a and 5b; "What may run in parallel"; the first paragraph of "Milestones and acceptance criteria"; CLAUDE.md.

- **ADRs and study notes.** Milestone 4 ends with "every component has its ADRs and study note". 5b adds two commands and 5a three faults, a writer switch and a reading rule, and neither part asks for a record or a note. The owner has to explain all of it.
- **The recording.** The parallel table says "the GIF last", and no criterion mentions it. `docs/demo/record.py` shows scenarios 3 and 5 only, so the GIF itself may not need to change; `docs/demo/demo.txt`, which is committed and holds every line the demo prints, does.
- **The order.** "The MVP is milestones 0 to 4 ... Each ends with its own check-in" does not cover 5a and 5b. That 5a comes first, and that each part ends with a check-in and a sign-off, is in the commit message and not in the spec.
- **CLAUDE.md** still lists "snapshot expiry with compaction (5)" under "Not there yet" and the order "0, 1, 2, 3a, 3b, 4". It is outside this change and has to follow it when the owner accepts.

**Replacement (first paragraph, add):** "Milestone 5 comes after the MVP, in two parts, 5a and then 5b. Each ends with its own check-in, and 5b starts only when the verifier has signed off 5a."

**Add to 5a and to 5b:** "what is new has its ADR, and the study notes that it touches are brought up to date."

**Add to 5b:** "`docs/demo/demo.txt` is recorded again from the demo of nine scenarios, and the GIF is drawn again from it."

### 2.2 Minor

#### F43. Minor. The criterion for the reused id does not say where it can be shown, and the error path has none

**Section:** run step 3; milestone 5a, first criterion; the verifier's row for 5a.

The rule is right (2.3), and stopping on two END markers with one id above the cursor is right too: inside one run the id is the key in I7, in C4's result and in the incident report's findings. Two gaps:

- No Postgres can be brought to use an id twice in a test, short of 2^32 transactions. The verifier's row lists this case apart from "on the real pipeline", but the criterion does not say that it is shown on a bronze that a test writes for itself. A verifier who reads only the criterion will look for a way on the real pipeline.
- "The run then stops with an error" has no criterion. A stop that writes something first would be worse than today's.

**Replacement (first criterion of 5a):** "on a bronze that a test has written for itself, with two source transactions of the same id, one at or below the cursor and one above it, a run applies the second one whole and nothing of the first, and `resolve` and the queries of the incident report show the changes of the second one only; with both above the cursor the run stops with an error that names the id, and writes nothing;"

#### F44. Minor. One `dev fault` cannot produce the second case of scenario 9, and the demo's own comparison fails after the first

**Section:** "Seeder", the delete fault; milestone 5a, last criterion; "Failure scenarios", the bullet on comparing Postgres and the lake.

- The fault writes the entry and the delete one after the other. "Also when an earlier run had published the line" needs a run between the two, so it is reachable only from test code that calls the two steps apart. The text should say which case the command writes.
- After scenario 9, silver has a line that Postgres does not. `silver_is_the_source` in `lake/demo.py` takes quarantined inserts off the source's ids and knows nothing of a quarantined delete, so every comparison after scenario 9 fails, and the second play stops in scenario 1. The S1 arithmetic for this case is in the spec; the demo's is not.

**Replacement (fault table, add):** "`dev fault` writes both transactions one after the other. The case in which a run publishes the entry in between is reached by the scenario's test, which writes the two apart."

**Replacement (demo bullet, add):** "The comparison counts the quarantined set in both directions: a quarantined insert is in Postgres and not in silver, a quarantined delete is in silver and not in Postgres."

#### F45. Minor. Names and leftovers

**Section:** commands table; "Invariants and contracts", the C5 row; "Failure scenarios".

- The three new faults and the one that puts the type back have no names, although the demo prints its commands "as a person would type them" and the README will quote them. Proposed: `delete-line`, `new-column`, `change-type`, `restore-type`.
- The C5 row still reads "or differs only by new nullable columns". With a declared column, a missing one passes too. Proposed: "The source schema matches the contract. A new nullable column passes, and so does a declared column that is not there yet."
- "plays the scenarios in order, with `resolve` between 3 and 4" was written for five scenarios; scenario 9 resolves as well. Proposed: drop the half sentence.

### 2.3 What I tried to break and could not

- **The rule for a reused id.** An event belongs to the first END marker of its id at or above its own LSN. Tried: an old transaction's events delivered again after the new marker; a new transaction's events in bronze before its marker; events of the new transaction below the cursor (it began before the cursor's transaction committed); several old markers. Each event lands with the right marker, as long as the run reads the old markers of the ids it takes, which the text asks for. The sample in ADR-0001 (BEGIN `764:29756368`, event at 29757280, END `764:29758760`) fits the rule's one assumption, that an event's LSN is below its own END marker's.
- **Scenario 9 against the checks, both cases.** After `resolve`, silver has both lines, the checkpoint has one fewer, and the quarantined delete counts minus one: S1 balances. I1, I2 and I6 see a whole entry. S2 skips the account of the deleted line and still checks the other, whose cached balance and lines agree with the source.
- **`migrate` against a run that lost its lock.** The lock decides "a run is active", so `migrate` goes ahead. The lost run can still write its branch with the old columns; PyIceberg's append asks only that the branch has not moved. Its file reads as NULL in the new column, and the run is blocked at the lock check before it publishes.
- **`migrate` against time travel and the audit.** PyIceberg 0.12.0 reads a snapshot by id with that snapshot's own schema (`DataScan.projection`). The audit therefore sees the new column only from the first branch written after `migrate`, and no check reads it.
- **The amount of a quarantined line as text.** See F41: the cast holds.
- **The writer swap in the demo's order.** After a full writer has committed, a reduced writer carries the lines offset unchanged and the full writer reads on from it. Only the first-commit case breaks (F36).
- **Leaving expiry and compaction out.** I looked for a version that keeps both hard rules and is worth building: expiring only bronze's old snapshots touches no data file, because every file of an append-only table is in the latest snapshot, and for the same reason it frees nothing. I found none.

## 3. Tooling claims

| Claim in the proposal | Result | Version checked | Where |
| --- | --- | --- | --- |
| PyIceberg has no compaction | Confirmed. The package has `expire_snapshots` and nothing that rewrites data files | 0.12.0, installed | `.venv/Lib/site-packages/pyiceberg/table/maintenance.py` |
| PyIceberg's expiry removes snapshots from the metadata and deletes no file | Confirmed for the client: `ExpireSnapshots._commit` sends one `RemoveSnapshotsUpdate` and skips branch and tag heads. Whether the catalog then deletes files is not in the pages I read; it does not matter while the part is left out | 0.12.0, installed | `.venv/Lib/site-packages/pyiceberg/table/update/snapshot.py` |
| Lakekeeper's documentation describes catalog jobs for expiry and for compaction | Confirmed. Both are off by default: `enable-expire-snapshots` defaults to `false`, and "Optimize is off by default" and needs workers that no Lakekeeper process runs by default. So nothing expires the snapshots that time travel and the reports name. The pages are "latest"; the menu lists Optimize from 0.15.x, and I did not find a page for 0.15.3 alone | docs "latest", 2026-12-30 | [table maintenance](https://docs.lakekeeper.io/docs/latest/table-maintenance/), [optimize](https://docs.lakekeeper.io/docs/latest/optimize/) |
| "Nothing expires snapshots or compacts small files" (known limit) | Confirmed for snapshots and data files. One addition: Lakekeeper deletes old metadata files after a commit by default since 0.10.0. That removes no snapshot | docs "latest" | same page |
| `decimal.handling.mode`: by default a decimal arrives as encoded bytes; `string` gives text | Confirmed. `precise` is the default and uses Kafka Connect's `Decimal` type, which plain JSON writes as base64; `string` gives "their formatted string representation" | Debezium 3.8 | [Postgres connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html) |
| Marker id is the transaction id, a colon and an LSN; the END marker's time is Postgres's | Confirmed: "Postgres transaction ID itself and LSN of given operation separated by colon"; `ts_ms` is the time "at the data source". `status` may compare it with `now()` in Postgres | Debezium 3.8 | same page |
| Debezium follows a column whose type changes while it streams, and follows it back | Needs the stack. The page gives `schema.refresh.mode`, default `columns_diff`, and says nothing about a type change in mid-stream | Debezium 3.8 | same page |
| `ALTER TABLE journal_lines ALTER COLUMN amount_minor TYPE numeric(20,2)` works on this schema as `ledger_owner`, and back | Needs a Postgres. I found nothing in `003_ledger.sql` that forbids it: no trigger names the column, the publication has no column list, and the balance check sums into `numeric`. I expect the rewrite to send no row events; that is from memory of Postgres and not checked | Postgres 18.7 | `source/schema/003_ledger.sql` |
| S1 can read the amount of a quarantined line that arrived as `100.00` | Confirmed by running the cast: `TRY_CAST('100.00' AS HUGEINT)` is 100, `TRY_CAST('JxA=' AS HUGEINT)` is NULL | DuckDB 2.0.1, in memory | `lake/audit/views/quarantined_lines.sql` |
| A schema change is one commit that adds no snapshot, and old rows read as NULL | Confirmed for PyIceberg by its source (schema updates and snapshot updates are separate). Through Lakekeeper 0.15.3 and for DuckDB's reader: needs the stack | PyIceberg 0.12.0 | `.venv/Lib/site-packages/pyiceberg/table/__init__.py` |
| Postgres uses a transaction id again after 2^32 transactions, and change capture sends 32 bits | Confirmed earlier by experiment | Postgres 18.7 | ADR-0009, section 4 |
| Nothing chosen needs a license key | Confirmed: the proposal adds no component. Lakekeeper's jobs are not used | | |

## 4. The verifier's two new rows

Both rows ask for the right kind of evidence. What they miss, against the criteria:

- **5a.** The state "before and after" names Postgres and silver, not the run records or bronze. Scenario 6 is about a run that leaves no record, and about a writer that is swapped twice. Add: "the run records; for the lines topic, that no (topic, partition, offset) is twice in bronze and none is missing after the swap; how many `journal_lines` events bronze has before and after the type is changed and put back, with no entry written" (the last settles the claim about the rewrite in section 3). If F36 is accepted, add: "a writer without a topic started on an empty table, and a full writer after it".
- **5b.** Missing against the criteria: `migrate` started while a run is active and while a publish is unfinished; C5 against a source without the column, with another type and with NOT NULL; `status` after a blocked run that follows a recent `complete` one; the three warning cases; that `status` wrote nothing, shown by every lake table's snapshot id before and after, as for `resolve` in milestone 4.
- **Both.** The owner's two standing instructions from milestone 4 (no request may leave this machine; call no DuckDB function whose I/O is not known) are in nobody's file. They apply to every later milestone, so they belong under "Rules" in `verifier.md` and not in each prompt (question 7).

Proposed rows:

```text
| 5a, failures | On the real pipeline, with Postgres, silver, the run records and bronze before and after: a run while one topic is held back, and the run after it, with no (topic, partition, offset) twice or missing; the type of `amount_minor` changed and put back, the entry of the fault in quarantine on C2, and the count of `journal_lines` events unchanged by the two type changes themselves; a line deleted that an earlier run had published, blocked, resolved and published. On a bronze of the test's own: two source transactions with one id, which events the run applied, what `resolve` and the report's query show, and the error with both above the cursor. A writer without a topic on an empty table, and a full writer after it |
| 5b, evolution | The three `main` snapshot ids and all rows of silver before and after `migrate`; `migrate` killed before its commit and run again, started during a run, and with a publish unfinished; C5 against a source without the declared column, with another type, and with NOT NULL; `status` with an old, a missing and a recent `complete` run and with a blocked run after a recent one, with its exit codes, and every lake table's snapshot id before and after it; the warning for too many, too few, none and too few runs; `dev demo` played twice on one stack, with its times |
```

## 5. Questions for the owner

1. **Should `status` exit non-zero when the newest run is blocked although the published data is within the limit?** Suggested answer: no. The exit code says one thing, the age; the blocked runs are always printed (F38).
2. **When the source has a declared column and silver does not, should the run say so and go on, stay silent as proposed, or refuse until `migrate` has run?** Suggested answer: say so and go on. Refusing would end scenario 7's point, that an additive change does not stop the pipeline (F40).
3. **Should the changed-type fault write its own entry, so that scenario 8 in the demo also shows the quarantine on C2?** Suggested answer: yes. One fault, one scenario, and the fifth Debezium setting is then something the demo shows and not only a test (F41).
4. **Is a demo of about four minutes for nine scenarios acceptable, 15 seconds of it a timeout that cannot be shortened?** Suggested answer: yes, up to five minutes, with the real times in the 5b check-in (F37).
5. **Keep the row-count warning?** Suggested answer: keep it, with the definitions of F39 and the sentence that says what it is worth. It is the first part to drop if 5b grows.
6. **Should the GIF stay with scenarios 3 and 5?** Suggested answer: yes. Record `demo.txt` again and draw the same two scenarios from it (F42).
7. **Should the two standing instructions for the verifier go into `verifier.md` now?** Suggested answer: yes, as two lines under "Rules".

## 6. Proposed changes

Each line can be accepted or rejected by itself.

- [ ] F36: the writer stores the offset of every topic, also of one it does not read; say how it is started without a topic.
- [ ] F36: one sentence that scenarios 2 and 6 change how the writer runs and not what it writes.
- [ ] F36: two criteria in 5a, for the offsets of a reduced writer and for no duplicate and no gap after scenario 6.
- [ ] F37: name the timeout of scenario 6 and the wait before its run.
- [ ] F37: replace "a minute and a half" by a budget that the 5b check-in measures.
- [ ] F38: the exit codes of `status` in one reading; blocked runs always printed; runs without a record; exit code 2.
- [ ] F38: a criterion that `status` writes nothing and waits for no lock.
- [ ] F39: define the lines of a run for the first run, for zero or fewer, and for an even number of runs; "the latest `complete` run".
- [ ] F39: one sentence on what the number follows.
- [ ] F39: drop the criterion "a run with an unusual number of lines, or after a long pause, still publishes".
- [ ] F40: `init` creates silver without declared columns.
- [ ] F40: the run says when it leaves out a declared column that the source has; one criterion for it.
- [ ] F41: the changed-type fault writes one entry between two fault merchants, with whole amounts.
- [ ] F41: say in the row of the fifth setting how S1 reads the text.
- [ ] F41: extend scenario 8's expected result, and drop the fifth criterion of 5a.
- [ ] F42: say that 5a comes before 5b and that each has a check-in and a sign-off.
- [ ] F42: a criterion for ADRs and study notes in 5a and in 5b.
- [ ] F42: a criterion for `demo.txt` and the GIF in 5b.
- [ ] F42: update "Current state" and "Workflow" in CLAUDE.md when the owner accepts (outside the spec).
- [ ] F43: the first criterion of 5a names the test's own bronze and the error path.
- [ ] F44: say which case `dev fault` writes for the delete.
- [ ] F44: the demo's comparison counts a quarantined delete.
- [ ] F45: name the four new fault kinds.
- [ ] F45: the C5 row of the checks table.
- [ ] F45: drop "with `resolve` between 3 and 4".
- [ ] Section 4: the two rows of `verifier.md` as proposed there.
- [ ] Section 4: the two standing instructions under "Rules" in `verifier.md`.

## 7. What could not be settled without the stack

1. **Debezium 3.8.0 across the type change.** That it sends `100.00` as text for an entry written while the column is `numeric(20,2)`, and whole numbers again after `bigint` is back, without a restart.
2. **The two `ALTER TABLE` statements.** That they run on this schema as `ledger_owner`, and that the rewrite puts no row event on the lines topic.
3. **The times.** What scenarios 6 to 9 add to the demo, how long a checkpoint takes to reach bronze through the reduced writer, and so which timeout is safe (F37). Also the second play of nine scenarios, with topics four times as large, and what the four new scenario tests and a longer demo test add to the stack job in CI, which took 16.5 of its 45 minutes at the last run.
4. **DuckDB 2.0.1 after `migrate`.** That `ledgerlake query` shows NULL in the new column for lines published before, and that `AT (VERSION => <an older snapshot>)`, which scenario 5 and the incident reports use, still reads a table whose schema has changed since.
5. **Lakekeeper 0.15.3.** That it takes PyIceberg's schema change as a commit without a snapshot, and that snapshot expiry is off in that exact version as it is in the documentation of "latest".
