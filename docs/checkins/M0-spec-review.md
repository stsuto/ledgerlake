# M0: spec review

Reviewed: `SPEC.md` 0.1, `CLAUDE.md`, `docs/review/known-issues.md`. Date: 2026-12-27.
Nothing was run except read-only machine checks. "Confirmed" below means confirmed in documentation or source code, not by execution.

## 1. Verdict

**Ready after the listed changes.** The write-audit-publish idea holds, but two chosen components no longer meet the project's own rules (Redpanda and MinIO), the publish call the design rests on is not in any released PyIceberg, and the run as written can lose, duplicate or permanently block transactions. Each blocker has a specific fix below; the spike should not start until F1 to F9 are decided, because they change what the spike has to prove.

## 2. Findings

F1 to F9 are blockers. "Txn" means a Postgres source transaction.

### F1. Blocker. Redpanda is not open source, and its repository is archived

**Section:** Summary (decisions), Architecture table; `CLAUDE.md` stack rules.

The GitHub repository is archived and read-only. Redpanda's announcement of 2026-11-12 says Streaming is no longer source available from 26.3.1. The current Community Edition licence forbids modification and redistribution and caps use at 50 cores. Older releases (26.2 and earlier) are under the Business Source License, which is source-available, not open source. No licence key is needed at this scale, so the "no license keys" rule is met; "open-source components only" is not.

**Replacement (table row):** "Event log | Apache Kafka, single KRaft node, `apache/kafka-native` image | Apache-2.0, and a native binary, so Debezium stays the only JVM process. The image is documented for development and testing, which is what this is."

Replace "Redpanda" with "Kafka" throughout, except where Redpanda Connect is explained as rejected.

### F2. Blocker. MinIO is archived and its images are gone

**Section:** Architecture table, Repo layout.

`minio/minio` is archived ("no longer maintained", source only). The Docker Hub repositories `minio/minio` and `minio/mc` return 404, so a compose file that names them cannot start. The Lakekeeper example the spec cites no longer uses MinIO: it uses Silo, a maintained AGPL-3.0 fork, and that example now also starts Jupyter, Trino and StarRocks and uses the tag `latest-main`, so it cannot be copied as is.

**Replacement (table row):** "Object storage | Silo (`pgsty/silo`), a maintained MinIO fork | AGPL-3.0, S3 API, and one of the stores Lakekeeper tests vended credentials against. Fallback: SeaweedFS (Apache-2.0), also tested by Lakekeeper."

### F3. Blocker. `fast_forward_branch` is not in released PyIceberg, and the obvious substitute can silently drop published data

**Section:** Architecture ("Documents ... fast-forwarding `main`"), Applier step 7, Milestone 0.

The API docs site shows `fast_forward_branch`, but it was merged on 2026-09-10, after 0.12.0 (2026-09-01), the latest release. It is absent from the 0.12.0 source.

0.12.0 has `set_current_snapshot(ref_name=...)`. It checks that `main` has not moved since the table was loaded, but **not** that `main` is an ancestor of the branch. Breaking sequence:

1. Run A and run B both branch from `main` = S0.
2. A publishes SA.
3. B loads the table (now `main` = SA) and calls `set_current_snapshot("audit_B")`.
4. `main` becomes SB, whose parent is S0. A's rows are gone and nothing raises.

The same happens if the branch was never created: in 0.12.0 an append to a missing branch starts a parentless snapshot, and publishing it replaces the whole table.

**Replacement (step 7, first sentence):** "On a pass, for each table: load the table once; stop unless `main`'s snapshot is an ancestor of the audit branch's snapshot (`is_ancestor_of`); then set `main` to the branch's snapshot in one commit made from that same loaded metadata. The catalog rejects the commit if `main` moved after the load. When a PyIceberg release contains `fast_forward_branch`, use it instead."

**Also add:** "Only one run is active at a time, enforced by a Postgres advisory lock held for the length of the run. The lock is released if the process dies." Without it, a second run can branch between A's first and second table publish and end half published itself.

### F4. Blocker. "Incomplete ones wait for the next run" contradicts "load events after the offsets of the last run"

**Section:** Applier steps 1 and 2.

Txn T1 has its `transactions` row in bronze but not its postings; T2, later, is complete. The run applies T2 and records its end offsets.

- If those offsets are past T1's row, the next run never reads that row. T1 is lost.
- If they are held before T1, the next run reads T2 again and, since postings are appended, inserts T2 twice.

A second problem: applying T2 without T1 breaks commit order. If T1 is a deposit and T2 spends it, I5 blocks a correct ledger and R2 fails.

**Replacement (steps 1 and 2):** "The run's cursor is a single number: the commit LSN of the last applied source transaction, taken from the END marker. Take the END markers with a higher LSN, in LSN order. A source transaction is complete when bronze holds as many distinct (table, primary key, LSN) events for its transaction id as the marker's `event_count`. Apply the longest unbroken run of complete transactions from the cursor and stop at the first incomplete one."

This needs no per-partition offsets in the applier, and a marker that Debezium sends twice is skipped because its LSN is not above the cursor.

### F5. Blocker. A crash between publish commits, then a re-run, doubles postings, and only R1 and R2 can notice

**Section:** Applier steps 3 and 7, Invariants.

The run publishes `accounts`, `transactions`, `postings`, then dies before marking the run record complete. The next run starts from the last *complete* record, branches from the new `main`, and appends the same postings again. Step 3 removes duplicates only within the events of one run. The same happens when Debezium restarts and re-sends events that an earlier run already applied (its docs say to expect this).

I1, I2 and I6 all pass, because a balanced transaction applied twice is still balanced. R1 and R2 would block, and every later run would block too.

**Replacement (add to step 7):** "Before the first table is published, append a run record with state `publishing`, the cursor and the three target snapshot ids. After the last table, append the state `complete`. On start, if the newest record is `publishing`, finish that publish first: skip each table whose `main` already is the target. Only then start a new run."

**Replacement (add an invariant):** "Primary keys are unique in every silver table. Block the run."

**Acceptance criterion to add to milestone 3:** "Tests kill the run after each publish commit and before the `complete` record; the next run ends with no duplicate and no missing row."

### F6. Blocker. A blocked or quarantined batch can never be cleared

**Section:** Applier steps 4 and 7, Invariants, Failure scenarios.

*Blocked.* Scenario 3 leaves an unbalanced transaction in bronze, which is never rewritten. The cursor does not move past it, so every later run reads it again and blocks again. Scenario 4 ("the rest of the run published") and any later publish are then impossible in the order the demo plays them.

*Quarantined.* If a quarantined transaction is real, it is in Postgres and not in silver. R1 (counts and totals), R2 (balances) and possibly I5 then fail on every run. "Quarantine and publish the rest" and "R1 and R2 block" cannot both hold.

The text also disagrees with itself: the Architecture diagram sends a failed audit to quarantine, step 7 keeps the branch, and step 4 quarantines before the audit.

**Replacement (new paragraph after step 7):** "A blocked source transaction is cleared only by `ledgerlake resolve --source-tx <id> --reason <text>`, which appends to `ops.resolutions`. Later runs move resolved transactions to quarantine instead of applying them. Quarantined transactions are listed in the run record. The source-consistency checks leave them out on the Postgres side, and I5 and R2 skip the accounts they touch and report those accounts as degraded."

**Replacement (Architecture):** "A failed audit blocks the run: the branch is kept, an incident report is written, and the published tables are untouched. Rows that break their contract are quarantined before the audit." Change the diagram's fail edge to "Blocked, incident report".

**Replacement (demo):** play `resolve` between scenarios 3 and 4 and assert that the next run publishes.

### F7. Blocker. R2 cannot be computed as written, and R1 compares two different clocks

**Section:** Invariants, R1, R2 and the watermark paragraph.

*R2.* `balances` holds only the current value. By the time the audit reads it, later transfers have changed it, so "`balances` in Postgres at the watermark" does not exist. Rebuilding it from postings would compare postings with postings and never test `balances`.

*R1.* The watermark is Debezium's `source.ts_ms`, which is the **commit** time. The source tables have only `posted_at`, normally set when the transaction **starts**. A transfer that starts at 10:00:00 and commits at 10:00:20 is counted by Postgres as older than a 10:00:10 watermark and is not in the lake. The grace period only makes this rarer, and a tuned wait is what `CLAUDE.md` forbids for races.

**Replacement (whole paragraph):** "A run starts by writing a checkpoint. In one Postgres transaction it locks `postings` and then `balances` in `SHARE` mode, reads the posting count, the totals per currency and every balance, inserts them as one row in `source_checkpoints`, and commits. Writers wait for that moment, so every source transaction is either fully before or fully after the checkpoint in commit order. The checkpoint row is captured by Debezium like any other table. The run waits until it reaches bronze, applies source transactions up to and including it, and compares silver with the numbers read directly from Postgres. There is no watermark and no grace period."

This adds a table to the data model, so it is question 5 for the owner.

### F8. Blocker. Bronze has no transaction markers, their ids do not match by string, and snapshot rows never get one

**Section:** CDC and bronze layer, Applier step 2.

- **No place for markers.** Debezium writes BEGIN and END to a separate topic, `<prefix>.transaction`. The spec has "one topic per table", and the bronze envelope has no field for marker data. Step 2 depends on them.
- **Ids differ inside one transaction.** The marker `id` is `txId:LSN`, where the LSN is that of each event. The Debezium docs' own example has BEGIN `571:53195829` and END `571:53195832`. Grouping by the id string gives one group per event.
- **Initial snapshot.** Snapshot rows bypass the transaction monitor (read in the 3.8.0.Final source), so they carry no transaction data and get no END. Under step 2 they never become complete and are never applied.

**Replacement (Change capture):**

- "Bronze also stores the transaction topic, with `source_table = '_transaction'` and the marker JSON in `after`. `source_tx_id` holds only the Postgres transaction id, the part of Debezium's id before the colon."
- "Every topic has one partition."
- "The connector runs with `snapshot.mode=no_data` and starts before the first write to the ledger. A row with `op = 'r'` blocks the run."
- "`REPLICA IDENTITY FULL` on captured tables, so `before` is filled. `tombstones.on.delete=false`."

Without `REPLICA IDENTITY FULL`, `before` holds at most the key and I4 cannot check a status change.

### F9. Blocker. The bronze writer is not exactly-once when two writers overlap, or when one batch misses a partition

**Section:** CDC and bronze layer, last paragraph.

*Overlap (a rebalance, or a restart while the old process still runs).* Both load snapshot S0 and read offsets 100 to 199. A commits S1. B's commit conflicts, and PyIceberg 0.12.0 **retries it automatically** (`commit.retry.num-retries` defaults to 4, and appends skip conflict validation). B's rows land on top of S1 and offsets 100 to 199 are in bronze twice.

*Missing partition.* If the snapshot property lists only the partitions in that batch, a restart after a batch without the postings topic finds no offset for postings.

*Foreign snapshot.* If the scenario 3 script appends to the bronze table directly, the newest snapshot has no offsets at all.

**Replacement:** "The writer assigns itself all partitions and does not join a consumer group, so there is no rebalance. Every commit stores the next offset of **every** partition, carried forward when unchanged. `bronze.cdc_events` has `commit.retry.num-retries = 0`, so a writer whose table state is out of date fails and exits instead of appending. After any commit error, including a lost response, the process exits; the restart reads the offsets from the table. Only the bronze writer appends to bronze: injected faults enter upstream of it."

**Acceptance criterion to add to milestone 2:** "Two writers started on the same offsets leave no duplicate (topic, partition, offset)."

### F10. Should fix. The transfer path does not define replay (options A and B only; option C removes it)

**Section:** Ledger domain model, Ledger service API.

- **Concurrent retry.** Two requests with the same key both find nothing in step 1. The second fails on the unique constraint at insert, which the spec does not handle, so the client gets a 500 instead of the stored response.
- **No stored response.** `transactions` has `request_hash` but nowhere to keep a status code and body.
- **`POST /accounts`** must take an idempotency key, but `accounts` has no columns for one.
- **`failed` rows.** A 422 must be replayable, so it needs a stored row. A `failed` transaction has no postings, so I2 blocks the run.
- **`pending`** is never visible, because the transfer is one database transaction.

**Replacement:** "An `idempotency_keys` table holds `(client_id, key)` as primary key, `request_hash`, `status_code` and `response_body`. The first statement of every write is `INSERT ... ON CONFLICT DO NOTHING` into it. If no row was inserted, read the existing row and return it, or 409 if the hash differs. 422 outcomes are stored there and create no `transactions` row." Drop `status` and `failed` from `transactions`, and limit I2 accordingly.

### F11. Should fix. Database rules the spec implies but does not state

**Section:** Ledger domain model.

- The zero-sum trigger fires on postings, so a transaction with no postings commits. Add a deferred trigger on `transactions` that requires at least two.
- "Reversed once" needs `UNIQUE (reverses_id)`; checking first and inserting later races.
- Nothing ties a posting's currency to its account's. Add a composite foreign key `(account_id, currency)`.
- The lock query needs an explicit `ORDER BY` on the account id.

### F12. Should fix. The first run has no `main` to branch from

**Section:** Applier step 5.

A new Iceberg table has no snapshot, and `create_branch` needs a snapshot id. PyIceberg's own check of the commit requirement rejects a non-main ref on a table with no snapshots.

**Replacement (add to step 5):** "`ledgerlake init` creates each silver table and commits one empty snapshot to `main`. This is the only write to `main` outside publish." State the same exception in `CLAUDE.md`. Whether an empty append produces a snapshot through Lakekeeper is for the spike.

### F13. Should fix. C5 cannot see what it checks, and C1 fires first

**Section:** Invariants, C1 and C5; scenario 8.

Row images are JSON, so a column's type and nullability are not visible in them. In scenario 8 the changed `amount_minor` fails C1 in step 4, so every transaction is quarantined and the run publishes nothing useful, instead of "blocked on C5".

**Replacement (C5):** "Before any row is validated, compare `information_schema.columns` in Postgres with the contract. A new nullable column passes; anything else blocks the run."

### F14. Should fix. Adding a column changes `main` before the audit

**Section:** Scenario 7; `CLAUDE.md`, "main changes only through publish".

An Iceberg schema belongs to the table, not to a branch. Adding `memo` to `silver.postings` is visible to readers of `main` at once, even if the run then fails.

**Replacement (add to scenario 7):** "Schema changes to silver are additive, nullable, and made by a separate `ledgerlake migrate` step. They change the table's schema without changing any published row."

### F15. Should fix. Forged events do not test the pipeline they claim to test

**Section:** Scenarios 3 and 4.

A forged transaction without matching markers never becomes complete, so it is never audited, and with F4's rule it stalls everything behind it. Forging the markers too means the test depends on our copy of Debezium's format.

**Replacement (Injected by):** "A superuser session with `session_replication_role = replica`, which turns off triggers and foreign keys, writes the bad rows to Postgres. Debezium then captures a real transaction with real markers." For scenario 4, currency must be enforced by a foreign key, not a `CHECK`, because this setting does not switch off `CHECK` constraints.

Scenario 3's expected result becomes "blocked, with I1 among the failed checks", because R2 also fails.

### F16. Should fix. "Events delivered twice" is not what scenario 2 tests

**Section:** Scenario 2.

Killing the writer after its commit tests that the offsets are right. No event is delivered twice. The real source of duplicates is a Debezium restart.

**Replacement:** rename scenario 2 to "Writer killed after its commit". Add scenario "Events delivered twice: messages already in the topic are produced again, byte for byte. Bronze holds both copies, silver holds one row." Note that bronze then legitimately holds two rows for one change, so "no duplicate rows in bronze" must mean no duplicate (topic, partition, offset).

### F17. Should fix. Upsert fails when a row changes twice in one run

**Section:** Applier step 5.

PyIceberg's `upsert` raises if the input has two rows with the same key, for example an account created and updated in one run.

**Replacement (add to step 3):** "For accounts and transactions, keep only the newest image per primary key, by LSN. I4 reads the full event list, not the reduced one."

### F18. Should fix. Milestone 2 publishes before the gate exists

**Section:** Milestones 2 and 3; `CLAUDE.md` hard rule on `main`.

Milestone 2 needs rows in published `silver.postings`, but the gate arrives in milestone 3.

**Replacement (milestone 2):** "The run already has the branch, audit and publish steps, with two checks: I1 and unique primary keys. Milestone 3 adds the rest."

### F19. Should fix. Rolling back a table strands the cursor

**Section:** Scenario 5 ("rollback command documented").

If `silver.postings` is rolled back, the cursor still points past the removed rows and they are never applied again. It is also a write to `main` outside publish.

**Replacement:** "Time travel only. Rollback is not offered; the README says why."

### F20. Minor. Small inconsistencies

- `ADR-001` in milestone 0; `ADR-0001` in `CLAUDE.md` and `docs/adr/README.md`. Use `ADR-0001`.
- "Seven questions ... each has a fallback": the ones on the Debezium runtime, the three-table commit and memory have none. Say "the ones that could stop the project have a fallback".
- `docs/checkins/` and `reports/incidents/` are missing from the repo layout.
- `quarantine.rejected_events` is written before publish, so a crashed run writes it again. Add `run_id` and count only rows from complete runs.
- R4 has no defined result with few runs or when all runs have the same size. Say "skipped until ten complete runs".
- `outbox_events` is captured but no MVP check or table uses it.

### What I tried to break and could not

- **Lock order:** `FOR UPDATE` in ascending account id does not deadlock for transfers and reversals, given the explicit `ORDER BY`.
- **Bronze crash before the commit:** uploaded Parquet files are orphans that no reader sees; the restart reads the same offsets again.
- **Crash after the branch write, before publish:** `main` is untouched; the branch is left over and needs cleaning up.
- **Counts in the spec:** fifteen checks, nine scenarios, six endpoints, five packages and five test layers all add up.

## 3. Tooling claims

| Claim | Status | Version checked | Link |
| --- | --- | --- | --- |
| Debezium is open source | Confirmed, Apache-2.0, active | 3.8.0.Final (2026-12-17) | [releases](https://debezium.io/releases/3.8/) |
| Debezium supports the Postgres we would use | Confirmed: 15 to 19 tested. Postgres 19.0 is the newest, 18.7 the safer pin | 3.8 | [releases](https://debezium.io/releases/3.8/) |
| Transaction metadata has per-table event counts | Confirmed, with the traps in F8. Filtered tables (`balances`) are not counted, read in source | 3.8.0.Final | [docs](https://debezium.io/documentation/reference/stable/connectors/postgresql.html#postgresql-transaction-metadata) |
| Counts stay right when Debezium dies mid-transaction | Needs the spike. Source shows counters restored from offsets | 3.8.0.Final | [source](https://github.com/debezium/debezium/blob/v3.8.0.Final/debezium-connector-common/src/main/java/io/debezium/pipeline/txmetadata/TransactionMonitor.java) |
| Debezium Server or Kafka Connect | Either writes to Kafka. Recommend Server: one container, `kafka` sink, offsets in a file on a volume. Transaction topic through the sink: needs the spike | 3.8 | [docs](https://debezium.io/documentation/reference/stable/operations/debezium-server.html) |
| Redpanda is an acceptable open-source event log | **Wrong** (F1). No key needed under 50 cores | 26.2.2 last on GitHub, 26.3.2 image | [announcement](https://www.redpanda.com/blog/r2-the-engine-of-engines), [licence](https://www.redpanda.com/legal/redpanda-community-edition-license), [repo](https://github.com/redpanda-data/redpanda) |
| Kafka without a second JVM process | Confirmed: GraalVM native image, "well-suited for non-production development and testing" | `apache/kafka-native:4.4.0` | [image](https://hub.docker.com/r/apache/kafka-native) |
| Redpanda Connect `postgres_cdc` needs an enterprise licence | Confirmed. The spec's link uses the old name, `pg_stream` | current docs | [docs](https://docs.redpanda.com/redpanda-connect/components/inputs/pg_stream) |
| Redpanda Connect `iceberg` output needs an enterprise licence | Confirmed | introduced in 4.82.0 | [docs](https://docs.redpanda.com/redpanda-connect/components/outputs/iceberg) |
| MinIO is usable | **Wrong** (F2): archived 2026-04-25, images removed | last release 2025-10-15 | [repo](https://github.com/minio/minio) |
| Silo is a maintained replacement | Confirmed, AGPL-3.0, active | `RELEASE.2026-12-26T00-00-00Z` | [repo](https://github.com/pgsty/silo) |
| Lakekeeper is an Apache-licensed REST catalog | Confirmed, active. Needs Postgres 15 or newer | 0.15.3 (2026-12-11) | [repo](https://github.com/lakekeeper/lakekeeper) |
| Lakekeeper has a minimal Postgres and MinIO example | **Wrong now**: uses Silo and starts Jupyter, Trino and StarRocks | 0.15.3 | [example](https://github.com/lakekeeper/lakekeeper/blob/v0.15.3/examples/minimal/docker-compose.yaml) |
| Storage credentials work for both clients | Confirmed in docs: turn on `sts-enabled`, because DuckDB cannot use remote signing | 0.15.3 | [docs](https://github.com/lakekeeper/lakekeeper/blob/v0.15.3/docs/docs/storage.md) |
| PyIceberg appends to a branch and creates branches | Confirmed in source. Never append to a branch that does not exist (F3) | 0.12.0 (2026-09-01) | [source](https://github.com/apache/iceberg-python/blob/pyiceberg-0.12.0/pyiceberg/table/__init__.py) |
| PyIceberg fast-forwards `main` | **Wrong for any release** (F3). On `main` only | 0.12.0 | [PR 3649](https://github.com/apache/iceberg-python/pull/3649) |
| Q1: `upsert` accepts `branch` | Confirmed: also takes `snapshot_properties`. The fallback is not needed | 0.12.0 | [source](https://github.com/apache/iceberg-python/blob/pyiceberg-0.12.0/pyiceberg/table/__init__.py) |
| Q2: snapshot properties survive through Lakekeeper | Needs the spike. PyIceberg writes them into the snapshot summary | 0.12.0 / 0.15.3 | [docs](https://py.iceberg.apache.org/api/) |
| Q5: three tables in one commit | Half confirmed: Lakekeeper has `POST /transactions/commit`. PyIceberg has no client for it, so we would call it by hand | 0.15.3 / 0.12.0 | [source](https://github.com/lakekeeper/lakekeeper/blob/v0.15.3/crates/lakekeeper/src/api/iceberg/v1/tables.rs) |
| Q6: DuckDB reads a named branch | Not in the 2.0 docs; the pull request is still open. Reading by snapshot id with `AT (VERSION => id)` is documented. Whether that works for a branch-only snapshot needs the spike | 2.0.1 (2026-11-20) | [docs](https://duckdb.org/docs/2.0/core_extensions/iceberg/overview.html), [PR 1942](https://github.com/duckdb/duckdb-iceberg/pull/1942) |
| DuckDB `MERGE INTO` is merge-on-read only, no branch syntax shown | Confirmed | 2.0 docs | [docs](https://duckdb.org/docs/2.0/core_extensions/iceberg/writing_to_iceberg.html) |
| Q7: the stack fits a GitHub runner | Needs the spike. Public repos get 4 CPUs, 16 GB RAM, 14 GB disk. Disk is the tighter limit | 2026-12-27 | [docs](https://docs.github.com/en/actions/reference/runners/github-hosted-runners) |
| Python packages install on Windows and Python 3.14 | Confirmed from the wheel lists for PyIceberg, DuckDB, PyArrow, confluent-kafka and SQLAlchemy. Not installed | current on PyPI | [pypi.org](https://pypi.org/project/pyiceberg/) |
| Nothing else needs a licence key | Confirmed for Postgres, Kafka, Debezium, Lakekeeper, Silo, PyIceberg, DuckDB and uv | as above | as above |

One pinning trap: DuckDB downloads its Iceberg extension at install time, separately from the Python package. The spike should record the extension version and find out how to keep it fixed.

## 4. Known issues

**Issue 1, `make`: option A.** `make` and `just` are both missing on this machine. Use `uv run ledgerlake dev up | demo | test | lint`. Drop the optional `Makefile`: a second set of commands will drift. Replace every `make` in the spec, including the first paragraph.

**Issue 2, overlap: option C, with four changes to how it is written.** The strongest reason is not the duplicate portfolio piece but attention: F10 and F11 are all in the service, and none of them is what this project is meant to show.

1. *The owner supplies the table definitions.* Agents here cannot read the other repository, and "adopt its data model" would otherwise be a guess. Keep them as one versioned SQL file and call it the source contract.
2. *The seeder writes from several connections at once.* Transactions that interleave are what make assembly, commit order and the checkpoint worth testing. A single-connection seeder would hide F4 and F7.
3. *Drop "cached balance equals computed balance" from the invariants.* The lake does not capture `balances`, so this is R2 under another name.
4. *Replace scenario 1, do not just drop it.* Use the re-delivered events scenario from F16.

The cost is real: the "backend interviewer" reader is no longer served here, and the README must link to the other repository for that. Option B is the fallback if this repository has to stand alone for backend roles.

**Renaming R1 to R4: yes**, to "source consistency", with ids S1 to S4. This review keeps the R names so it can be read against the spec.

**Issue 3, not yet specified:**

- Verifier and check-in note: section 8.
- Parallel work inside milestones:

| Milestone | Can run in parallel | Must be in order |
| --- | --- | --- |
| 0, spike | Nothing. One person should be able to follow it | Compose, then CDC, then bronze, then branch and publish |
| 1, source schema and seeder (option C) | CI and lint setup; the seeder, once the schema is merged | Schema first |
| 2, skeleton | Bronze writer; applier assembly against recorded events | The envelope and run-record schemas first; the end-to-end test last |
| 3, gate | Contracts C1 to C5; invariants; incident report | Checkpoint before R1 and R2; `resolve` last |
| 4, demo | README and study notes; demo command | GIF last |

**Issue 4, tooling claims:** re-checked in section 3. Three claims from the same day's check were wrong: Redpanda, MinIO and `fast_forward_branch`. The last was missed because the docs site describes unreleased code, so the spike should read the source at the pinned tag.

### Scope and order

**Cut from the MVP:** the outbox, R4, the coverage badge, and (with option C) the API. R3 can stay as one line in the run record.

**Missing, so a builder would have to guess:** how a run is triggered in `dev up` (suggest: only by the demo and by hand, no loop), the checkpoint, how to clear a blocked run, the run-record schema and its states, and what `dev down` deletes. That last one matters: if Kafka's volume is reset and bronze's is not, stored offsets point at the wrong events. Reset all volumes together.

**Milestone order is right**, with F18's change. Add two items to the spike, because both can change the design: the publish step from F3 with a deliberate conflict, and Debezium killed in the middle of a transaction.

## 5. Machine check

| Tool | Status | Version | Note |
| --- | --- | --- | --- |
| Docker Desktop | Found, running | 4.55.0 | Current is 4.103.0. Later releases include security fixes; updating is the owner's call |
| Docker Engine | Found | 29.1.3 | Linux containers on WSL 2 |
| Docker Compose | Found | 2.40.3 | |
| Memory for Docker | 15.4 GiB, 12 CPUs | | Machine has 31.6 GiB. 24 containers from other projects were running and using about 3.8 GiB |
| Disk used by Docker images | 27.4 GB | | 16.6 GB reclaimable |
| git | Found | 2.45.1 | `core.autocrlf` is `true` globally; `.gitattributes` has to keep scripts LF |
| uv | Found | 0.13.1 | |
| Python | Found | 3.14.0 default; 3.13.3 and 3.12.3 | Pin one with `.python-version` |
| make | **Missing** | | See issue 1 |
| just | Missing | | Not needed with option A |
| gh | Found | not checked | |
| Java | Found | 21.0.12 | Not needed on the host |
| Host ports | 8080 is taken by another project | | 5432, 8181, 9000, 9001, 9092 and 8000 had no listener. Make host ports settings in `.env` |

## 6. Questions for the owner

1. Which event log replaces Redpanda? **Suggested answer: Apache Kafka, using the `apache/kafka-native` image.**
2. Which object store replaces MinIO? **Suggested answer: Silo, with SeaweedFS as the fallback.**
3. Known issue 2: A, B or C? **Suggested answer: C with the four changes in section 4, and I will paste the other project's table definitions.**
4. Do we build on released PyIceberg 0.12.0 with our own short publish step, or wait for the release with `fast_forward_branch`? **Suggested answer: 0.12.0 with our own ancestor check.**
5. May the source database get a `source_checkpoints` table, and may each run briefly pause writers to fill it? **Suggested answer: yes; it replaces the watermark and the grace period with an exact comparison.**
6. When a real transaction is quarantined, should later runs keep publishing and report the affected accounts as degraded? **Suggested answer: yes.**
7. May a person clear a blocked transaction with `ledgerlake resolve` and a written reason? **Suggested answer: yes, and the demo shows it between scenarios 3 and 4.**
8. May we drop Debezium's initial snapshot and start capture before the first write? **Suggested answer: yes; list it as a known limit.**
9. If the spike shows that Lakekeeper can commit three tables at once, do we use it by calling the REST endpoint ourselves? **Suggested answer: no for the MVP; keep three commits and the `publishing` record, which are easier to explain, and list it as an extension.**
10. Known issue 1: `uv run ledgerlake dev ...` instead of `make`, with no `Makefile`? **Suggested answer: yes.**
11. Will you stop the other projects' containers when running the full stack? **Suggested answer: yes for the demo; the spike measures whether it is necessary.**

## 7. Proposed changes

Accept or reject each one. "C only" and "A/B only" depend on question 3.

**Stack**

- [ ] 1. Replace Redpanda with Apache Kafka (`apache/kafka-native`) in `SPEC.md` and `CLAUDE.md` (F1).
- [ ] 2. Replace MinIO with Silo in `SPEC.md` and `CLAUDE.md` (F2).
- [ ] 3. Correct the PyIceberg row: branches yes, fast-forward not in a release (F3).
- [ ] 4. Use Debezium Server as the runtime, subject to the spike.

**Capture and bronze**

- [ ] 5. Store transaction markers in bronze; define `source_tx_id` as the part before the colon; one partition per topic (F8).
- [ ] 6. `snapshot.mode=no_data`, `REPLICA IDENTITY FULL`, `tombstones.on.delete=false` (F8).
- [ ] 7. Bronze writer: no consumer group, all offsets in every commit, no commit retries, exit on any commit error (F9).

**Run and gate**

- [ ] 8. Use the commit LSN as the cursor and apply an unbroken run of complete transactions (F4).
- [ ] 9. Publish with an ancestor check, under an advisory lock (F3).
- [ ] 10. Add the `publishing` record and finish an interrupted publish on start (F5).
- [ ] 11. Add the unique primary key invariant (F5).
- [ ] 12. Add `ledgerlake resolve`, and define how quarantine affects I5, R1 and R2 (F6).
- [ ] 13. Fix the Architecture text and diagram on what a failed audit does (F6).
- [ ] 14. Replace the watermark and grace period with checkpoints (F7).
- [ ] 15. Add `ledgerlake init` with one empty snapshot per silver table (F12).
- [ ] 16. Run C5 first, against `information_schema` (F13).
- [ ] 17. Make silver schema changes a separate `migrate` step (F14).
- [ ] 18. Reduce to the newest image per key before upsert (F17).
- [ ] 19. Rename R1 to R4 to source consistency, S1 to S4.

**Source**

- [ ] 20. C only: replace the domain model and API sections with a source contract and a multi-connection seeder; milestone 1 becomes "source schema and seeder".
- [ ] 21. C only: drop I3 (idempotency keys) and the cached-balance invariant.
- [ ] 22. A/B only: add the `idempotency_keys` table and drop `pending` and `failed` (F10).
- [ ] 23. Add the missing database rules that apply to the chosen model (F11).
- [ ] 24. Cut the outbox from the MVP.

**Scenarios and milestones**

- [ ] 25. Inject faults in Postgres, not in bronze (F15).
- [ ] 26. Rename scenario 2; add the re-delivered events scenario (F16).
- [ ] 27. Remove the rollback command from scenario 5 (F19).
- [ ] 28. Milestone 2 publishes through a two-check gate (F18).
- [ ] 29. Add the two-writer test to milestone 2 and the crash tests to milestone 3 (F5, F9).
- [ ] 30. Add the publish conflict and the Debezium mid-transaction kill to the spike.
- [ ] 31. Move R4 and the coverage badge out of the MVP.

**Conventions**

- [ ] 32. Replace every `make` command with `uv run ledgerlake dev ...`; drop the `Makefile`.
- [ ] 33. Fix the small inconsistencies in F20. After the other changes, correct the number of checks and scenarios wherever the spec states one.
- [ ] 34. Install the verifier and the check-in template from section 8.

## 8. Proposed verifier agent and check-in template

### `.claude/agents/verifier.md`

```markdown
---
name: verifier
description: Checks a finished milestone against its acceptance criteria in SPEC.md. Writes tests and a report, never feature code. Use at the end of each milestone, before the check-in note.
model: opus
effort: high
tools: Read, Grep, Glob, Bash, PowerShell, Write
---

You check one milestone of this repository. You did not build it. Your job is to
find out whether each acceptance criterion is true, not to confirm that it is.

Read CLAUDE.md, SPEC.md and the ADRs for this milestone. Do not read the
builder's summary until you have your own result.

## Steps

1. Clone the repository into a new directory and work there. Run lint, type check
   and the full test suite. Record each command, its exit code and the commit.
2. For each acceptance criterion, find the test that proves it. Then break the
   behavior in your clone and confirm that the test fails. A test that still
   passes proves nothing: report the criterion as not proven.
3. For each crash or concurrency claim, run its test 20 times. One failure is a
   finding. Never add a sleep or a retry.
4. Try one failure the builder did not test. Say what you tried, even if it held.
5. Compare the tests with the previous milestone. Report every test that was
   deleted, skipped, or given a weaker assertion.
6. Search for: writes to a silver table's `main` outside publish and init, `float`
   in money code, `latest` image tags, secrets, and TODOs missing from the
   check-in note.

## Rules

- Change nothing outside `tests/verification/`. You may add tests there.
  The builder may not edit them.
- Never fix what you find. Report it.
- "Could not check" is a valid result. Say why.

## Report

Return a table with one row per criterion: criterion, met / not met / not proven,
the test, what you broke to see it fail, and the command with its output. Then list
the findings, worst first, each with the steps to reproduce it. End with one line:
"Signed off" or "Not signed off", and the reason.
```

**Evidence per milestone** (option C numbering; adjust if A or B is chosen):

| Milestone | The verifier must show |
| --- | --- |
| 0 | Every open question has a command and its real output; the publish conflict was provoked and rejected |
| 1 | The database itself rejects an unbalanced entry, a single-line entry and an update to a line, using direct SQL |
| 2 | Writer killed after its commit; two writers at once; both leave no duplicate (topic, partition, offset) |
| 3 | Each check fails on a bad fixture; the run killed at every step; a blocked run cleared with `resolve` |
| 4 | The README quickstart followed word for word in PowerShell on a clean clone |

### `docs/checkins/M<n>.md`

```markdown
# M<n>: <milestone name>

Commit: <hash>. Date: <date>. Verifier: signed off / not signed off.

## 1. Not done, shortcuts and known gaps
Everything that is missing, weaker than the spec, or a guess. Write "None" only if
the verifier agrees.

## 2. Acceptance criteria
| Criterion (copied from SPEC.md) | Met? | Test that proves it |

## 3. Verifier's findings
Each finding, and whether it was fixed (commit) or is still open.

## 4. Decisions made
Links to new ADRs, one line each. Changes to SPEC.md, with commit.

## 5. Changes to existing tests
Every test deleted, skipped or changed since the last check-in, and why.

## 6. Try it yourself
One thing to run by hand: the exact PowerShell command and what you should see.

## 7. Be ready to explain
Three questions an interviewer could ask about this milestone, and where in the
code the answer is.

## 8. Questions for you
Numbered, each with a suggested answer.
```
