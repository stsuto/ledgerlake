# M0: second spec review

Reviewed: `SPEC.md` 0.2 at commit `3a87119`, `CLAUDE.md`, ADR-0002, the verifier definition, the check-in template, `docs/review/recon-schema/V3__ledger.sql` and section 4 of the answers file. Date: 2026-12-27.
Nothing was run except read-only machine checks. "Confirmed" means confirmed in documentation or source code at the named version, not by execution. Findings are numbered from F21; F1 to F20 are in `M0-spec-review.md`.

## 1. Verdict

**Ready after the listed changes.** The 0.2 rewrite applied the first review almost completely, and the source setup, the checkpoint and the cursor hold up on paper and against the Debezium and Postgres sources. Three mechanisms around failed runs do not: the run after a quarantine blocks again (F21), a run blocked on a balance check does not name anything `resolve` can clear (F22), and a rejected publish leaves the pipeline stuck (F23). Those three are milestone 3 text and do not change the spike; F24 to F27 do, and should be in the spec before it starts.

## 2. Findings

### 2.1 New findings

"Txn" means a Postgres source transaction. F21 to F23 are blockers.

#### F21. Blocker. S1 is wrong on the first run after a quarantine

**Section:** "Blocked runs and quarantine"; S1; applier step 7.

The text says quarantined txns "are listed in the run record" and "S1 subtracts their lines from the checkpoint's counts and totals". It does not say which runs' txns. Each reading breaks:

- **Only this run's.** Run 5 quarantines T4 and publishes. Run 6 quarantines nothing, but T4 is still in Postgres, so the checkpoint counts it and silver does not. S1 blocks run 6 and every run after it.
- **Everything in `quarantine.rejected_events`.** Step 7 writes that table before the audit. Run 5 quarantines T4 and then blocks on T3. After `resolve`, run 6 quarantines T4 again. T4 is subtracted twice and S1 blocks. The first review's F20 said to count only rows from complete runs; 0.2 added the run id but not that rule.

Two more inputs break the subtraction:

- **A resolved delete (scenario 9).** Postgres has one line fewer than silver, so the line has to be added back, not subtracted.
- **Totals per currency.** Lines carry no currency. Joined through `accounts`, scenario 4's line on a missing account drops out of the totals but stays in the count.

**Replacement:** "The quarantined set of a run is every source transaction quarantined by an earlier `complete` run, plus those quarantined by this run. Rows in `quarantine.rejected_events` from runs that did not complete are ignored. S1 expects silver to equal the checkpoint minus the net effect of that set: an inserted line counts plus one and its amount, a deleted line minus one and its amount. A line's currency is its entry's currency, here and in the checkpoint."

#### F22. Blocker. A run blocked on I7 or S2 cannot be cleared, and I7 adds nothing to S2 as written

**Section:** I7; S2; "Blocked runs and quarantine".

Input: a balanced entry inserted without its counter updates, which is the case ADR-0002 builds I7 for. I7 and S2 fail and name an **account**. `resolve` needs a **source transaction**, and nothing in the incident report leads from one to the other. The run stays blocked until someone finds the txn by hand.

The same input fails S2 without I7: S2 compares the balance computed from the lines with `balance_minor` in Postgres, and those already differ. The claim that I7 is what catches it is not right.

**Replacement (I7):** "In each source transaction, the change of each account's `balance_minor` (`after` minus `before`) equals the signed sum of that transaction's lines on the account. Block the run." The before images exist because of `REPLICA IDENTITY FULL`. The check names the txn, and it needs no exception for degraded accounts, because it never looks at history.

**Replacement (S2):** "Each account's balance computed in the lake, and its cached `balance_minor` in `silver.accounts`, equal `balance_minor` in Postgres at the checkpoint." This keeps the test that account images arrive correctly.

**Add to `resolve`:** "It refuses a transaction id that is not in bronze above the cursor. The incident report says for each failed check whether `resolve` can clear it. A failure of S1 or S2 with no failing C or I check is a fault in the pipeline, and `resolve` does not apply." Without the first sentence, a mistyped id is stored and silently quarantines whichever real txn later gets that id.

#### F23. Blocker. A rejected publish leaves a record that every later run must finish and cannot

**Section:** "Publishing" steps 1 and 2; applier step 1; "Only one run is active at a time".

The `publishing` record is written **before** the ancestor check. Interleaving:

1. Run A holds the advisory lock. Its database connection drops (Postgres restart, laptop sleep), so the lock is released. A keeps running and does not notice.
2. Run B takes the lock, branches from S0 and works.
3. A publishes SA and writes `complete`.
4. B writes `publishing`, then the ancestor check stops it: `main` is SA, B's target descends from S0.
5. The newest record is now B's `publishing`. Every later run tries to finish it first, fails the ancestor check, and stops. No command clears this.

The ancestor check exists for exactly the case where the lock failed, so its failure path has to work. Also:

- "The newest run record" has no defined order. `ops.audit_runs` has no sequence number or time, and Iceberg rows have no order.
- In step 1, B drops A's branches while A may still be writing. PyIceberg 0.12.0 retries A's append against refreshed metadata, finds no branch, and starts a parentless snapshot. The ancestor check catches it, but it is one more way into step 5.

**Replacement (Publishing, steps 1 and 2):** "First check that the advisory lock is still held on the run's own connection, and that `main` of all three tables is an ancestor of its target. If not, append a record in state `blocked` with the reason and stop. Then append the `publishing` record. Then publish each table as described. If the catalog rejects the first table, append `blocked`. If it rejects a later one, stop and leave the record: some tables have moved and a person has to look."

**Add to `ops.audit_runs`:** "`seq`, one higher than the highest before it. 'Newest' and 'latest' mean the highest `seq`."

**Add to `init`:** "The silver tables have `commit.retry.num-retries = 0` as well, so no write to a branch is silently moved onto newer metadata."

**Add to milestone 3:** "Two runs started at once: the second refuses. A run whose lock was lost does not publish, and the next run succeeds."

#### F24. Should fix. The setup order leaves out half of what has to exist

**Section:** "The source is set up in this order"; commands table.

The four steps are right (see section 3), but a builder has to guess the rest:

- **Topics.** The writer "assigns itself all partitions". If topics are created on first use, a writer that starts first finds no `journal_lines` topic. When it picks the topic up later depends on client metadata refresh, and until then no entry is complete.
- **`ledgerlake init`.** Nothing says when it runs. The writer needs `bronze.cdc_events`; the run needs the empty snapshots.
- **A second `dev up`.** An owner with a few hours a week will stop the stack and start it again. Applying the schema twice fails.
- **A missing slot.** If the slot does not exist, Debezium creates one at the current position instead of failing (read in the 3.8.0.Final source), and the platform accounts from step 3 are never captured.
- **Traffic.** `dev up` "sets up the source in the order given", whose last step starts the seeder; `dev demo` "runs traffic". It is unclear which one starts it.

**Replacement:** "`dev up` does the following, and skips a step whose result already exists: 1. start Postgres, Kafka, Silo and Lakekeeper; 2. create the roles, then apply the schema as `ledger_owner`; 3. create the publication and the slot; 4. create the five topics (four tables and the transaction topic), one partition each, with automatic topic creation switched off; 5. run `ledgerlake init`; 6. insert the platform accounts, refusing if the slot does not exist; 7. start Debezium and the bronze writer. It starts no traffic. `ledgerlake dev seed` does, and `dev demo` calls it."

#### F25. Should fix. Four Debezium settings the design depends on are not stated, and their defaults are wrong here

**Section:** "Change capture".

In 3.8.0.Final:

| Setting | Default | Needed |
| --- | --- | --- |
| `plugin.name` | `decoderbufs`, which stock Postgres does not have | `pgoutput`, and the slot created with the same plugin |
| `publication.autocreate.mode` | `all_tables`: creates one if the name is wrong, and needs a superuser | `disabled`, so a wrong name stops the connector |
| `skipped.operations` | `t`: truncates are dropped | `none` |
| `slot.name` | `debezium` | The name created in setup |

With the default for truncates, a `TRUNCATE journal_lines` in a session with triggers off never reaches bronze. S1 blocks and names no txn.

**Replacement:** add the four settings to "Change capture", and change C4 to "No delete or truncate on a captured table".

#### F26. Should fix. The fallback for transaction completeness is wrong

**Section:** Open questions, item 4.

"Treat an entry as complete when its header row is in bronze and a later LSN has been seen on the lines topic." An entry has its header at LSN 99 and lines at 100 and 102. When only the line at 100 has arrived, a later LSN than the header has been seen, and the entry counts as complete without its second line. LSN order is also not commit order across txns, and the rule ignores account updates.

**Replacement:** "Fallback: send all captured tables to one topic with one partition, using a Debezium routing transform. A source transaction is then complete when an event of a later transaction follows it in that topic." Whether Debezium Server supports the transform is for the spike, and only if the counts turn out to be wrong.

#### F27. Should fix. Kafka deletes events after seven days, and the consumer can skip the gap silently

**Section:** "The bronze writer".

The broker default is `log.retention.hours=168`. Stop the bronze writer, leave the stack up for eight days, and restart it: the stored offset no longer exists. librdkafka then applies `auto.offset.reset`, whose default is `largest`, so the writer jumps to the end. The missing events are gone from Kafka, the counts never match, and every run times out.

**Replacement:** "Topics keep events for ever (`retention.ms=-1`); `dev down` is what removes them. The writer sets `auto.offset.reset=error` and exits if a stored offset is out of range. If the latest bronze snapshot has no offsets, the writer starts at the beginning only when the table is empty; otherwise it exits."

#### F28. Should fix. S3 always passes

**Section:** S3.

The newest source commit a run applies is its own checkpoint, written at the start of that run. S3 therefore measures how long the run took, never how stale the data was. It is also evaluated in step 9, before the publish it is measured to.

**Replacement:** "S3: at audit time, the oldest source transaction applied in this run was committed less than the freshness target ago. Warn." If that is not worth explaining, cut S3 and say fifteen checks.

#### F29. Should fix. Milestone 2 and 3 criteria do not match the mechanisms

**Section:** Milestones; Testing.

- **Milestone 2 names only `silver.journal_lines`,** but its check I1 needs the entry's currency and the account's currency. Say "all three silver tables".
- **Milestone 2 has no checkpoint** (it arrives in milestone 3), but steps 3 and 4 need one as the upper bound. Say: "Until milestone 3 a run has no checkpoint and applies the longest unbroken sequence of complete transactions."
- **The property layer is in no milestone.** Reordering and repetition belong to milestone 2, seeder traffic to milestone 1.
- **The advisory lock is in no criterion.** See F23.

#### F30. Should fix. The faults are not specified enough to give the stated results

**Section:** Seeder, faults; scenarios 1, 3 and 4; milestone 1; ADR-0002 section 5.

- **Missing fault.** ADR-0002 promises tests with an entry that lacks its counter updates, in milestones 1 and 3. The spec lists three Postgres faults and this is not one. It needs no superuser: `ledger_app` can do it. Add it to the list and to milestone 1's direct-SQL criterion ("accepted by the database").
- **Scenario 3.** Whether the counters are updated decides which checks fail. Say: "the counters are updated to match the lines, so I1 and I6 fail, and I7 and S2 pass".
- **Scenario 4.** "A line on an account that does not exist" could be one lone line. Say: "a balanced entry with one line on account id -1 and one on a fault merchant's account, whose counter is updated". A positive id could later be given to a real account.
- **Scenario 1.** Replayed after the run that applied them, the events are skipped by the cursor, and the test passes even if step 6 is deleted. Replay once before that run and once after it.
- **Lock order.** The fault scripts must also write lines before counters, or they can deadlock with the checkpoint.

#### F31. Should fix. The run has no role, and the docs already answer which one works

**Section:** Roles; Open questions, item 9.

`LOCK TABLE ... IN SHARE MODE` needs table-level `UPDATE`, `DELETE`, `TRUNCATE` or `MAINTAIN`. `INSERT` allows only up to `ROW EXCLUSIVE`, and `ledger_app`'s column grant on `accounts` does not count, because the server checks the table-level privilege. Triggers are irrelevant to it. `MAINTAIN` exists from Postgres 17.

**Replacement:** remove the question (ten remain) and add to Roles: "`ledger_run`, used by `ledgerlake run`, has `SELECT` on the source tables, `MAINTAIN` on `journal_lines` and `accounts`, and `INSERT` on `source_checkpoints`. This needs Postgres 17 or later." `SELECT` on every table also matters for C5: `information_schema.columns` shows only columns the current role has some privilege on, so a missing grant looks like a missing column.

#### F32. Should fix. A reversal of a quarantined entry blocks the pipeline

**Section:** C3, I4, Seeder.

T4 is quarantined, so its entry is not in silver. Later, someone corrects it with a reversal, which is the correction `CLAUDE.md` prescribes. The reversal points to an entry silver does not have, I4 blocks the run, and a second `resolve` is needed for a legitimate correction.

**Replacement (C3):** "Every line references an entry and an account, and every reversal an entry, that exist in published silver or earlier in this run, in commit order. Otherwise the source transaction is quarantined." I4 keeps "reversed at most once". Add to Seeder: "It never reverses an injected entry."

#### F33. Minor. C5 can miss a change made just after it runs

Step 2 compares the schema, step 3 writes the checkpoint. An `ALTER TABLE` committed in between puts new-format rows inside the run, and they are quarantined on C1 instead of blocking on C5 (the F13 problem in a smaller window). Compare the schema inside the checkpoint transaction, after the `SHARE` locks, which block `ALTER TABLE` on `journal_lines` and `accounts`, and lock `journal_entries` as well.

#### F34. Minor. The spec does not say where the END marker's LSN is

The cursor is that LSN. The marker has no LSN field, only the suffix of its `id`. Say: "For markers, `lsn` is the number after the colon. On an END marker it is the position just past the commit record, so it rises in commit order." The source confirms this (section 3).

#### F35. Minor. Small inconsistencies

- `SELECT ... FOR UPDATE ... ORDER BY id` is not valid SQL. `ORDER BY` comes before `FOR UPDATE`.
- The seeder inserts with `ON CONFLICT (business_key)`. Two connections reversing the same entry under different keys hit `reverses_entry_id` instead and raise. Say that a reversal's key is `reversal:<entry id>`.
- A crash between the `complete` record and dropping the branches leaves branches that step 1 does not cover ("runs that did not publish"). Say "drop every `audit_*` branch".
- `KICKOFF.md` still says there is no git repository, and prompt 2, which `CLAUDE.md` sends the reader to, says to initialise it and install the verifier. Both are done.
- ADR-0002 is marked accepted by the owner. Option C is; the cached balance and the setup order are among the unconfirmed items.
- ADR-0002 lists four differences "and nothing else". The run role would be a fifth.
- `.claude/agents/spec-reviewer.md` still lists the transfer write path and checks R1 and R2.

### 2.2 Were F1 to F20 applied?

| Finding | In 0.2 | Note |
| --- | --- | --- |
| F1 Redpanda | Applied | |
| F2 MinIO | Applied | |
| F3 fast-forward | Applied | The failure path is incomplete: F23 |
| F4 cursor | Applied | |
| F5 crash between publishes | Applied | As the `publishing` record and I8. See F23 |
| F6 blocked and quarantined | Applied incompletely | The effect on S1 is not defined across runs: F21 |
| F7 checkpoint | Applied | I could not break it |
| F8 markers, ids, snapshot | Applied | Slot first instead of "starts before the first write": better than proposed. F34 |
| F9 bronze writer | Applied | Retention is a new gap: F27 |
| F10 replay | Not applicable | Option C removed the service |
| F11 database rules | Applied | `V3` covers all four. Currency is checked by the deferred trigger instead of a composite foreign key; equivalent for this purpose |
| F12 `init` | Applied | When it runs is missing: F24 |
| F13 C5 first | Applied | Small window left: F33 |
| F14 `migrate` | Applied | But nothing in the MVP uses it (section 4) |
| F15 faults in Postgres | Applied | Shapes missing: F30 |
| F16 redelivery scenario | Applied | Timing missing: F30 |
| F17 newest image | Applied | |
| F18 two-check gate | Applied incompletely | I1 needs all three tables: F29 |
| F19 no rollback | Applied | |
| F20 small items | Applied except one | "Count only rows from complete runs" is missing: F21 |

### 2.3 The 14 decisions in section 4 of the answers file

| # | Decision | Position | Why |
| --- | --- | --- | --- |
| 1 | Capture the cached balance, add I7 | Agree, with I7 restated | S2 already catches the case; per source transaction it names what to resolve (F22) |
| 2 | Scenario 4 uses a missing account | Agree | Foreign keys are triggers and are switched off; `CHECK` is not. Fix the shape (F30) |
| 3 | Capture set up before the first row | Agree | The Debezium source starts from the slot's position when no offset is stored. The list is incomplete (F24) |
| 4 | Remove the service stack | Agree | |
| 5 | I3 and I4 restated | Agree | Move "reverses an entry that exists" to C3 (F32) |
| 6 | C4 checks account immutability | Agree | Also fail an update that has no `before` image, so a lost `REPLICA IDENTITY FULL` is caught |
| 7 | EUR, USD and JPY | Agree | JPY has no minor unit, which is a good test of the money code |
| 8 | Third state `blocked`, leftover branches dropped | Agree, with changes | Needs `seq` and a path for a rejected publish (F23). Dropping is safe: snapshots stay in the table metadata, so incident queries by snapshot id still work until milestone 5 expires snapshots |
| 9 | Advisory lock in the source database | Agree | Check it again just before publishing (F23) |
| 10 | Lines before counters | Agree | Checked against every seeder path, no deadlock. Must also hold for the fault scripts (F30) |
| 11 | Named crash points | Agree | |
| 12 | `dev test --fast` | Agree | |
| 13 | Verifier works in a fresh clone | Agree | The clone has no `.env` and its stack uses the same host ports (section 8) |
| 14 | Three more spike questions | Agree on two | The slot question is confirmed in source and is cheap to run. The `replica` one needs the spike. The role question is answered (F31) |

### 2.4 What I tried to break and could not

- **Checkpoint against the seeder.** A seeder txn holds its account row locks, then takes `ROW EXCLUSIVE` on `journal_lines`, then on `accounts`. The checkpoint takes `SHARE` in the same table order. Once it has `journal_lines`, no open txn sits between the two tables, so no cycle can form. `SELECT ... FOR UPDATE` takes only `ROW SHARE` on the table, which does not conflict. An open account-opening txn needs nothing the checkpoint holds.
- **"Wholly before or wholly after".** It needs three things, and all hold: the commit record is written before locks are released; every writer of lines or accounts takes one of the two locks; and the checkpoint takes both before its first read. The spec should state the last one: `LOCK TABLE` is the first statement of the transaction.
- **A run that crashes after its checkpoint.** The unused row is one more complete source transaction. The next run writes its own and passes over the old one.
- **Crash between any two publish steps, with the lock held.** Recovery skips tables already at the target and finishes. A second crash during recovery changes nothing.
- **Debezium restart in the middle of a txn.** In the source, counters are restored from the stored offset and a repeated BEGIN does not reset them, so the counts should stay right. Still for the spike.
- **Counts.** Sixteen checks, nine scenarios, five in the MVP, eleven questions, four packages and five layers all add up.

## 3. Tooling claims

New in 0.2, or resting on a detail the first review did not look at. Everything else: unchanged since the first review.

| Claim | Status | Version checked | Link |
| --- | --- | --- | --- |
| `session_replication_role = replica` turns off triggers and foreign keys | Confirmed. Superuser or a granted `SET` privilege | Postgres 19 | [docs](https://www.postgresql.org/docs/current/runtime-config-client.html) |
| It does not turn off `CHECK` or `UNIQUE` | Consistent with the docs, which name only triggers, rules and foreign keys. The spike will show it | Postgres 19 | same |
| Rows written in that session are still captured | Needs the spike. Expected: decoding reads the write-ahead log, and I found nothing that filters on this setting. The docs do not say it outright | Postgres 19 | [docs](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html) |
| `LOCK TABLE ... IN SHARE MODE` privileges | Confirmed: table-level `UPDATE`, `DELETE`, `TRUNCATE` or `MAINTAIN`. Read in the server source too | Postgres 19 | [docs](https://www.postgresql.org/docs/current/sql-lock.html), [source](https://github.com/postgres/postgres/blob/REL_19_0/src/backend/commands/lockcmds.c) |
| `MAINTAIN` covers `LOCK TABLE` | Confirmed, from Postgres 17 | 17 and 19 | [17 notes](https://www.postgresql.org/docs/17/release-17.html), [privileges](https://www.postgresql.org/docs/current/ddl-priv.html) |
| A slot can be created before any data exists | Confirmed: it needs no data and keeps the log from that point | Postgres 19 | [docs](https://www.postgresql.org/docs/current/logicaldecoding-explanation.html) |
| `snapshot.mode=no_data` then streams from that slot | Confirmed in docs and source: with no stored offset it starts at the slot's flushed position, not the current one. Run it once in the spike | Debezium 3.8.0.Final | [docs](https://debezium.io/documentation/reference/stable/connectors/postgresql.html), [source](https://github.com/debezium/debezium/blob/v3.8.0.Final/debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/PostgresStreamingChangeEventSource.java) |
| The END marker's id carries the commit position | Confirmed: Debezium uses the COMMIT message's LSN, and Postgres sends the end of the commit record there | 3.8.0.Final, Postgres 19 | [Debezium](https://github.com/debezium/debezium/blob/v3.8.0.Final/debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/pipeline/txmetadata/PostgresTransactionMonitor.java), [Postgres](https://github.com/postgres/postgres/blob/REL_19_0/src/backend/replication/logical/logical.c) |
| Event counts survive a restart | Source supports it; needs the spike | 3.8.0.Final | [source](https://github.com/debezium/debezium/blob/v3.8.0.Final/debezium-connector-common/src/main/java/io/debezium/pipeline/txmetadata/TransactionMonitor.java) |
| Debezium defaults fit the design | **Wrong** for four settings (F25) | 3.8.0.Final | [connector](https://github.com/debezium/debezium/blob/v3.8.0.Final/debezium-connector-postgres/src/main/java/io/debezium/connector/postgresql/PostgresConnectorConfig.java), [common](https://github.com/debezium/debezium/blob/v3.8.0.Final/debezium-connector-common/src/main/java/io/debezium/config/CommonConnectorConfig.java) |
| `REPLICA IDENTITY FULL` gives complete `before` images | Confirmed: old values of all columns are logged. The table owner sets it | Postgres 19 | [docs](https://www.postgresql.org/docs/current/sql-altertable.html) |
| Creating the publication | Confirmed: needs table ownership and `CREATE` on the database, so `ledger_owner` with that grant | Postgres 19 | [docs](https://www.postgresql.org/docs/current/sql-createpublication.html) |
| `FOR UPDATE` works with only a column grant | Confirmed: `UPDATE` on one column is enough | Postgres 19 | [docs](https://www.postgresql.org/docs/current/sql-select.html) |
| `information_schema.columns` shows the whole schema | **Only for a role with privileges on it** (F31) | Postgres 19 | [docs](https://www.postgresql.org/docs/current/infoschema-columns.html) |
| `commit.retry.num-retries = 0` means one attempt | Confirmed. A lost response raises without deleting files, and the REST client retries only on authentication errors, so exit and re-read is safe | PyIceberg 0.12.0 | [table](https://github.com/apache/iceberg-python/blob/pyiceberg-0.12.0/pyiceberg/table/__init__.py), [REST](https://github.com/apache/iceberg-python/blob/pyiceberg-0.12.0/pyiceberg/catalog/rest/__init__.py) |
| A rejected publish is not retried by PyIceberg | Confirmed: a commit that only moves a ref fails at once | 0.12.0 | same |
| An ancestor check exists | Confirmed: `is_ancestor_of`, which also returns true when both are the same snapshot, so an unchanged table publishes cleanly | 0.12.0 | [source](https://github.com/apache/iceberg-python/blob/pyiceberg-0.12.0/pyiceberg/table/snapshots.py) |
| An empty append creates a snapshot | Confirmed on the client side; through Lakekeeper needs the spike | 0.12.0 | [source](https://github.com/apache/iceberg-python/blob/pyiceberg-0.12.0/pyiceberg/table/__init__.py) |
| Kafka keeps events as long as needed | **Wrong by default**: seven days (F27) | 4.4.0 | [config](https://github.com/apache/kafka/blob/4.4.0/config/server.properties) |
| An out-of-range offset raises an error | **Wrong by default**: jumps to the end (F27) | librdkafka `master` on 2026-12-27; check at the pinned version | [config](https://github.com/confluentinc/librdkafka/blob/master/CONFIGURATION.md) |

No new component needs a license key.

## 4. Known issues

All four are decided and applied. Issue 1 (no `make`), issue 2 (option C) and issue 4 (tooling claims): nothing to add. Issue 3 (verifier, template, parallel work): see section 8.

### Scope

**Smaller to build than 0.1, not smaller to explain.** Milestone 1 lost an API, a framework stack, request idempotency and an outbox. Milestone 3 gained the checkpoint, recovery, `resolve`, degraded accounts and an exact S1, and is now where most of the project's difficulty sits. One check-in for all of it is too much for a few hours a week.

What I would change:

- **Split milestone 3 in two, each with its own check-in.** 3a: checkpoint, S1 and S2, run records, recovery and the crash tests. 3b: the remaining checks, quarantine, `resolve`, the incident report and scenarios 1, 3 and 4.
- **Move `ledgerlake migrate` to milestone 5.** Only scenario 7 uses it, and that is "Later". No MVP milestone builds it today.
- **Move the delete injection to milestone 5** with scenario 9. A fixture is enough to test C4.
- **Cut S3** unless F28's version is worth explaining.

Keep the cached balance, the three currencies and the four entry types: they cost little and make the ledger believable.

A known limit to add to the README: if a real source transaction is quarantined, it usually touches a platform account such as `BANK_CASH`. That account is then degraded for good, and S2 no longer checks it.

## 5. Machine check

| Tool | Status | Version | Note |
| --- | --- | --- | --- |
| Docker Engine and Compose | Found, running | 29.1.3, 2.40.3 | Unchanged |
| Memory for Docker | 15.4 GiB, 12 CPUs | | Unchanged. 24 containers of other projects are running |
| Docker images | 29.8 GB | | 27.4 GB at the first review |
| git, uv, Python | Found | 2.45.1, 0.13.1, 3.14.0 | Unchanged. `core.autocrlf` is still `true`; the committed `.sql` files are LF |
| make, just | Missing | | Not needed |
| Host ports in use by containers | 8080, 54321 to 54324, 54327, 55321 to 55324, 55327, 63760, 63766 | | None is a default port of this stack except 8080 |

## 6. Questions for the owner

1. Do you confirm the 14 decisions in section 4 of the answers file, with the changes in table 2.3? **Suggested answer: yes.**
2. Should I7 compare counters and lines per source transaction, so that a failure names what to resolve? **Suggested answer: yes; S2 keeps the comparison of whole balances.**
3. Do we require Postgres 17 or later and give the run its own role with `MAINTAIN`? **Suggested answer: yes.**
4. Do we split milestone 3 into 3a and 3b, each with a check-in? **Suggested answer: yes.**
5. Do `migrate` and the delete injection move to milestone 5? **Suggested answer: yes.**
6. Do we fix S3 or cut it? **Suggested answer: cut it; fifteen checks, and the run record still stores the times.**
7. May the spike start once F24 to F27 are in the spec, with F21 to F23 applied in the same edit? **Suggested answer: yes, one edit to version 0.3, then the spike, with no third full review.**

## 7. Proposed changes

Accept or reject each one.

**Before the spike**

- [ ] 35. Replace the setup order with the full `dev up` sequence, including topics and `init`; add `dev seed` (F24).
- [ ] 36. State the four Debezium settings; add truncate to C4 (F25).
- [ ] 37. Replace the completeness fallback (F26).
- [ ] 38. Keep Kafka events for ever; `auto.offset.reset=error`; define a missing offset (F27).
- [ ] 39. Add the `ledger_run` role, require Postgres 17, remove the role question and say "ten questions" (F31).
- [ ] 40. Define `lsn` for markers (F34).

**Run and gate**

- [ ] 41. Define the quarantined set and the signed S1 arithmetic (F21).
- [ ] 42. Restate I7 per source transaction and extend S2 to the cached balance (F22).
- [ ] 43. `resolve` checks the id; the incident report says what `resolve` can clear (F22).
- [ ] 44. Check the lock and all three ancestors before the `publishing` record; define a rejected publish; add `seq`; no commit retries on silver (F23).
- [ ] 45. Move the reversal reference to C3, judged in commit order (F32).
- [ ] 46. C4 fails an account update without a `before` image (item 6).
- [ ] 47. Compare the schema inside the checkpoint transaction, and state that `LOCK TABLE` comes first (F33, 2.4).
- [ ] 48. Cut S3, or replace it with the wording in F28.

**Source, scenarios and milestones**

- [ ] 49. Add the missing-counter fault; specify the shapes of scenarios 3 and 4 and the timing of scenario 1 (F30).
- [ ] 50. Milestone 2: all three silver tables, no checkpoint yet; assign the property tests to milestones 1 and 2 (F29).
- [ ] 51. Milestone 3: add the two-runs and lost-lock tests (F23).
- [ ] 52. Split milestone 3 into 3a and 3b.
- [ ] 53. Move `migrate` and the delete injection to milestone 5.
- [ ] 54. Add the platform-account limit to the README's known limits (section 4).

**Documents**

- [ ] 55. Fix the items in F35: the lock query, the reversal key, dropping every `audit_*` branch, `KICKOFF.md`, ADR-0002's status and list of differences, the reviewer definition.
- [ ] 56. Update the verifier as in section 8.

## 8. Verifier agent and check-in template

**Template: right as installed.** No change.

**Verifier: right, with four additions.**

1. **Step 1, the clone's environment.** The clone has no `.env`, because it is not committed, and its stack asks for the same host ports as the working copy. Add: "Stop the working copy's stack first. Copy `.env.example` to `.env` in the clone. Run `dev down` in the clone before deleting it, or its volumes stay behind."
2. **Evidence, milestone 0.** Add: "Debezium killed in the middle of a source transaction, with the event counts before and after; `main` moved to a branch by the publish step."
3. **Evidence, milestone 1.** Add: "The database accepts a balanced entry without its counter updates; the seeder runs from several connections without a deadlock or a negative available balance."
4. **Evidence, milestone 3.** Add: "Two runs started at once; the run after a quarantine publishes; the run after a rejected publish publishes." These are the cases in F21 and F23. If milestone 3 is split, the first and last belong to 3a and the middle one to 3b.

It is also not stated who commits the verifier's tests. Suggested: the main session commits them unchanged, in a commit of their own.
