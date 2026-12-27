# Ledger-to-lakehouse: project spec

Spec version 0.2 · 2026-12-27 · this file is the source of truth for the repo

Version 0.2 applies the accepted findings of `docs/checkins/M0-spec-review.md`. The owner's answers, and the decisions that followed from the real source schema, are in `docs/checkins/M0-spec-review-answers.md`. Finding numbers such as F4 refer to the review.

## Summary and goals

Ledgerlake (working name) captures every change of a small double-entry ledger into an Iceberg lakehouse. No batch reaches the published tables until it passes contract, ledger-math and source-consistency checks. The whole system runs on one machine with `uv run ledgerlake dev demo` and no cloud account.

The repo has to work for three readers:

- **Recruiter, 30 seconds.** The top of the README shows the architecture diagram, a demo GIF and green CI badges.
- **Data platform interviewer.** CDC with exactly-once landing, write-audit-publish on Iceberg branches, quarantine, time travel and schema evolution.
- **Backend interviewer in payments.** Served by the companion repository `payment-ledger-recon`, whose ledger data model is this project's source. The README links to it.

Decisions already made:

- Python for every component we write.
- Open-source components only, with no license keys.
- No Spark or Flink. Debezium is the only JVM process.
- Iceberg’s own table branches for write-audit-publish, not Nessie or lakeFS.
- The source is a schema and a seeder, not a service (ADR-0002).

Non-goals: this is not a payment processor. It holds no card data, moves no real money and implements no card or bank protocols. It is also not a performance benchmark and not a multi-node deployment.

## Architecture

Data moves through three stages in one compose file, and only the last stage can change what readers see.

```mermaid
flowchart TD
  subgraph S1["Source system"]
    SD["Seeder<br/>concurrent traffic and faults"] --> PG[("Postgres<br/>journal and accounts")]
  end
  subgraph S2["Change capture"]
    DBZ["Debezium Server<br/>reads the WAL"] --> KF["Kafka<br/>one topic per table, plus markers"] --> BW["Bronze writer<br/>exactly-once commits"] --> BR[("Bronze change log<br/>Iceberg, append-only")]
  end
  subgraph S3["Write, audit, publish"]
    AP["Applier<br/>whole source transactions"] --> AB["Audit branch<br/>isolated snapshot"] --> AG{"Audit gate<br/>checks every batch"}
    AP -- broken contract --> Q["Quarantine"]
    AG -- pass --> PUB[("Published tables<br/>main, moved forward")]
    AG -- fail --> BL["Blocked<br/>branch kept, incident report"]
  end
  PG --> DBZ
  BR --> AP
```

Everything runs on Silo object storage, a Lakekeeper catalog and DuckDB for checks.

A failed audit blocks the run: the branch is kept, an incident report is written, and the published tables are untouched. Rows that break their contract are quarantined before the audit. Bronze keeps every raw event either way.

| Component | Choice | Why this one |
| --- | --- | --- |
| Source schema | Plain SQL files, applied in order | The source contract, modelled on `payment-ledger-recon` (ADR-0002) |
| Seeder | Python with `psycopg`, explicit SQL | Several connections at once, so source transactions interleave |
| Source database | Postgres with `wal_level=logical` | Transactions, constraints and logical replication in one place |
| Change capture | Debezium Server with the Postgres connector | Open source, and one container without a Kafka Connect cluster. Redpanda Connect’s [`postgres_cdc` input](https://docs.redpanda.com/redpanda-connect/components/inputs/pg_stream) and [`iceberg` output](https://docs.redpanda.com/redpanda-connect/components/outputs/iceberg) need an enterprise license |
| Event log | Apache Kafka, single KRaft node, `apache/kafka-native` image | Apache-2.0, and a native binary, so Debezium stays the only JVM process. The image is documented for development and testing, which is what this is |
| Object storage | Silo (`pgsty/silo`), a maintained MinIO fork | AGPL-3.0, S3 API, and a store Lakekeeper tests against. Fallback: SeaweedFS (Apache-2.0) |
| Iceberg catalog | [Lakekeeper](https://github.com/lakekeeper/lakekeeper) | Apache-licensed REST catalog |
| Table writes | [PyIceberg](https://py.iceberg.apache.org/api/) | Appends and upserts to a branch and creates branches. No released version moves `main` to a branch, so publishing is our own step |
| Row contracts | Pydantic 2 | One model per captured table |
| Checks and queries | DuckDB | SQL over Arrow scans for the audit; reads published tables through the catalog |
| Tooling | uv, ruff, mypy strict, pytest, Hypothesis, testcontainers | Fast feedback for agents and reviewers |
| CI | GitHub Actions | Free for public repos; badges on the README |

Redpanda and MinIO, named in spec 0.1, were replaced for the reasons in findings F1 and F2. The evidence for every row is the tooling table in the review. None of it has been run: the spike runs each one, and ADR-0001 records the exact pinned versions.

PyIceberg owns every write to Iceberg. DuckDB’s [`MERGE INTO` on Iceberg](https://duckdb.org/docs/2.0/core_extensions/iceberg/writing_to_iceberg.html) is not used; it is merge-on-read only and its docs show no branch syntax.

The code splits into four Python packages in one repo: `source` (the schema and the seeder), `lake.bronze`, `lake.applier` and `lake.audit`. A single CLI, `ledgerlake`, runs every lake step and every developer command. All commands work the same in PowerShell and on Linux; there is no `Makefile`.

| Command | Does |
| --- | --- |
| `uv run ledgerlake dev up` | Starts the stack and sets up the source in the order given under "Source contract" |
| `uv run ledgerlake dev down` | Stops the stack and deletes all its volumes together |
| `uv run ledgerlake dev demo` | Starts the stack, runs traffic and plays the MVP scenarios |
| `uv run ledgerlake dev test` | Runs every test layer. `--fast` leaves out the two compose-backed layers |
| `uv run ledgerlake dev lint` | Runs ruff and mypy |
| `uv run ledgerlake init` | Creates the lake tables |
| `uv run ledgerlake run` | One applier and audit run |
| `uv run ledgerlake resolve` | Clears a blocked source transaction |
| `uv run ledgerlake migrate` | Applies an additive schema change to silver |

`dev down` always deletes every volume. If Kafka’s volume were reset and bronze’s were not, the offsets stored in bronze would point at different events.

Nothing runs on a schedule. The bronze writer runs continuously; a run starts only when the demo or a person calls it. Host ports are settings in `.env`, with defaults in `.env.example`.

## Source contract

The source is a double-entry journal in Postgres, modelled on the ledger of `payment-ledger-recon`. Money moves only by inserting a journal entry whose debits equal its credits.

| Table | Key columns | Rules |
| --- | --- | --- |
| `accounts` | `id`, `code`, `merchant_id`, `currency`, `normal_side`, `allow_negative`, `balance_minor`, `held_minor`, `version`, `created_at` | One account per code, merchant and currency. Only the three counters `balance_minor`, `held_minor` and `version` ever change |
| `journal_entries` | `id`, `entry_type`, `business_key`, `currency`, `reverses_entry_id`, `metadata`, `created_at` | Never updated or deleted. `business_key` is unique. `reverses_entry_id` is unique, so an entry is reversed at most once |
| `journal_lines` | `id`, `entry_id`, `line_no`, `account_id`, `side`, `amount_minor` | Never updated or deleted. At least two per entry. `side` is `DEBIT` or `CREDIT` |
| `source_checkpoints` | `id`, `line_count`, `totals`, `balances`, `created_at` | Ledgerlake’s own table, one row per run. See "Checkpoints" |

Money rules:

- Amounts are positive integers in minor units. A line’s `side` says whether it is a debit or a credit. No floats anywhere in the codebase.
- An account’s balance is expressed on its `normal_side`: the sum of its lines on that side minus the sum of its lines on the other side. `balance_minor` caches that number.
- Currencies are EUR, USD and JPY, with no conversion. Every line of an entry is on an account in the entry’s currency.
- Account codes are `PROCESSOR_RECEIVABLE`, `BANK_CASH`, `FEE_REVENUE` and `SUSPENSE` for the platform’s own accounts, one per currency, and `MERCHANT_PAYABLE`, one per merchant and currency. Only a merchant account may not go negative.
- An account’s available balance is `balance_minor - held_minor`. `held_minor` is part of the contract, but the seeder places no holds, so it stays zero in the MVP.

The database enforces these rules for every writer, including SQL that bypasses the seeder:

- **Balanced entries.** Deferred constraint triggers on entries and lines reject a commit unless the entry has at least two lines, equal debits and credits, and one currency.
- **Append-only journal.** Triggers reject `UPDATE`, `DELETE` and `TRUNCATE` on the journal tables for every role, and the seeder’s role has no such grant.
- **Constraints.** `amount_minor > 0`, unique `business_key`, unique `reverses_entry_id`, and a non-negative available balance on merchant accounts.

The database does not enforce that `balance_minor` equals the lines. A balanced entry inserted without the matching counter updates commits. The lake checks this (I7).

Roles: `ledger_owner` owns the objects and applies the schema. `ledger_app`, used by the seeder, may select and insert, and may update only the three counters of `accounts`. `ledger_cdc` is the replication role Debezium connects with.

The schema is an adapted copy of `V3__ledger.sql` from `payment-ledger-recon` at commit `e9be5fc`; the snapshot is in `docs/review/recon-schema/`. The differences are the role names, the separate step for the platform accounts, the `source_checkpoints` table and `REPLICA IDENTITY FULL` on the captured tables. Ledgerlake does not follow later changes to that project.

The source is set up in this order, so that the change stream holds every row ever written and Debezium needs no initial snapshot:

1. Apply the schema: tables, triggers and roles.
2. Create the publication and the logical replication slot.
3. Insert the platform accounts.
4. Start Debezium, then the seeder.

## Seeder

The seeder writes realistic traffic from several connections at once and, on request, deliberately broken data.

How an entry is written, in one database transaction:

1. Lock the `accounts` rows of every account involved with `SELECT ... FOR UPDATE ... ORDER BY id`. The ascending order prevents deadlocks between connections.
2. Check the available balance of each merchant account the entry lowers. If it is not enough, roll back and skip the entry.
3. Insert the entry with `ON CONFLICT (business_key) DO NOTHING`. If the key already exists, roll back: the entry was written before.
4. Insert the lines, then update `balance_minor` and `version` of each account. Lines come before counters because the checkpoint’s lock order relies on it.
5. Commit. The deferred triggers reject the commit if the entry is not balanced.

The seeder generates entry ids and `created_at` values itself, as a service would. It opens a merchant’s account in its own transaction before the first entry that uses it.

| Entry type | Lines |
| --- | --- |
| `CAPTURE` | Debit `PROCESSOR_RECEIVABLE`; credit `MERCHANT_PAYABLE` and `FEE_REVENUE` |
| `SETTLEMENT` | Debit `BANK_CASH`; credit `PROCESSOR_RECEIVABLE` |
| `PAYOUT` | Debit `MERCHANT_PAYABLE`; credit `BANK_CASH` |
| `REVERSAL` | The mirrored lines of an earlier entry, with `reverses_entry_id` set |

Traffic comes from several connections, four by default, each writing in its own transactions. Interleaved source transactions are what make assembly, commit order and the checkpoint worth testing. The seeder takes a random seed, so a run of traffic can be repeated.

Faults are injected upstream of bronze, never into it:

- **In Postgres.** A superuser session with `session_replication_role = replica` writes the bad rows. That setting turns off triggers and foreign keys, so Debezium captures a real source transaction with real markers. It does not turn off `CHECK` or `UNIQUE` constraints. The seeder can write an unbalanced entry, a line on an account that does not exist, and a delete of a journal line.
- **In Kafka.** A script produces again, byte for byte, messages that are already in a topic.

Injected faults use merchant accounts created for the purpose, so the platform accounts stay fully checked.

## CDC and bronze layer

Bronze is an append-only Iceberg table of raw change events, written exactly once and never blocked by the audit gate.

Change capture:

- Debezium Server captures `accounts`, `journal_entries`, `journal_lines` and `source_checkpoints`. It runs with `snapshot.mode=no_data` and streams from the slot created during setup. A snapshot-read event in bronze blocks the run.
- Each table gets its own Kafka topic. Debezium’s transaction metadata is switched on, so a separate transaction topic carries a BEGIN and an END marker for each source transaction, and the END marker carries the event count per table. Every topic has one partition.
- The captured tables have `REPLICA IDENTITY FULL`, so the `before` image of an update is complete. `tombstones.on.delete` is off.
- One journal entry is one source transaction in the stream: one insert on `journal_entries`, its inserts on `journal_lines`, and one update on `accounts` for each account it touches.

Bronze table `bronze.cdc_events` has one fixed envelope schema for every source table:

| Column | Holds |
| --- | --- |
| `source_table`, `op` | Which table changed and how: create, update, delete or snapshot read |
| `lsn`, `source_tx_id`, `source_ts` | Position and time of the change in Postgres |
| `topic`, `partition`, `offset` | Position of the event in Kafka |
| `key`, `before`, `after` | Row key and row images as JSON strings |
| `batch_id`, `ingested_at` | Which bronze commit wrote the row, and when |

Markers are stored in the same table, with `source_table = '_transaction'` and the marker JSON in `after`. `source_tx_id` holds only the Postgres transaction id. Debezium’s marker id is that id followed by a colon and an LSN, and the LSN differs between the events of one transaction, so the full id cannot be used to group them.

Keeping row images as JSON makes bronze immune to source schema changes. Typed columns appear only in silver.

The bronze writer is a Python Kafka consumer that commits in micro-batches:

- It assigns itself all partitions and does not join a consumer group, so there is no rebalance.
- Each Iceberg commit stores the next offset of every partition in its snapshot properties, carried forward when a partition had no new events. Data and offsets therefore commit atomically.
- On start, the writer reads the offsets from the latest bronze snapshot and seeks there.
- `bronze.cdc_events` has `commit.retry.num-retries = 0`. PyIceberg otherwise retries a conflicting append, which would let a second writer with stale table state append the same offsets again. With no retries that writer fails and exits.
- After any commit error, including a lost response, the process exits. The restart reads the offsets from the table.
- Only the bronze writer appends to bronze.

"No duplicate in bronze" means no duplicate (topic, partition, offset). Bronze can hold two rows for one source change when Debezium sends it twice; the applier removes those.

## Applier and audit gate

Silver tables change only when a run writes to an isolated branch, passes every check, and moves `main` forward to it. A failed run leaves `main` exactly as it was.

Only one run is active at a time. A run holds a Postgres advisory lock in the source database for its whole length, and the lock is released if the process dies. Without it, a second run could branch between the first run’s table publishes.

Before the first run, `ledgerlake init` creates the lake tables and commits one empty snapshot to `main` of each silver table, because a branch needs a snapshot to start from.

One run of `ledgerlake run`:

1. **Recover.** If the newest run record is in state `publishing`, finish that publish first, skipping each table whose `main` is already the target. Drop audit branches left by earlier runs that did not publish.
2. **Check the source schema.** Compare `information_schema.columns` in Postgres with the contract (C5). A new nullable column passes; anything else blocks the run before any row is read.
3. **Checkpoint.** Write a checkpoint in the source (see "Checkpoints") and wait until its source transaction and every earlier one are complete in bronze. If that does not happen within the configured time, the run fails and `main` is untouched.
4. **Read.** The run’s cursor is a single number: the commit LSN of the last applied source transaction, taken from the latest `complete` run record. Take the END markers with a higher LSN, in LSN order, up to and including the checkpoint’s.
5. **Assemble.** A source transaction is complete when bronze holds as many distinct (table, primary key, LSN) events for its transaction id as its END marker counts. Apply the longest unbroken sequence of complete transactions from the cursor and stop at the first incomplete one. Source transactions are therefore applied whole and in commit order, and a marker that arrives twice is skipped because its LSN is not above the cursor.
6. **Deduplicate.** Drop repeated events by source table, primary key and LSN. For `accounts`, keep only the newest image per primary key, because an upsert rejects two rows with one key. Checks on individual changes read the full event list.
7. **Validate rows.** Parse each row image against its Pydantic contract and run C1 to C3. If any row of a source transaction fails, the whole source transaction goes to `quarantine.rejected_events` with the run id and a reason, and none of its events is applied. Source transactions cleared with `resolve` are quarantined in the same way.
8. **Write.** Create a branch `audit_<run_id>` on each silver table from the head of `main`. Append entries and lines; upsert accounts. The run never writes to a branch it did not just create: PyIceberg starts a parentless snapshot for a missing branch, and publishing that would replace the table.
9. **Audit.** Run every invariant and source-consistency check against the branch snapshots with DuckDB.
10. **Publish or block.** On a pass, publish as described below. On a fail, keep the branches for inspection, write an incident report, append a run record in state `blocked`, and exit non-zero.

Silver tables are `silver.accounts`, `silver.journal_entries` and `silver.journal_lines`.

### Publishing

Iceberg branches are per table, so publishing three tables is three commits, not one. The publish step makes an interrupted publish finishable:

1. Append a run record in state `publishing`, with the cursor and the three target snapshot ids.
2. For each table, in a fixed order: load the table once; stop unless `main`’s snapshot is an ancestor of the target snapshot; set `main` to the target in one commit made from that same loaded metadata. The catalog rejects the commit if `main` moved after the load.
3. Append a run record in state `complete`, then drop the branches.

The ancestor check is ours because PyIceberg 0.12.0 has no `fast_forward_branch`, and its `set_current_snapshot` does not check ancestry: it would let a stale run replace rows that another run published (F3). When a PyIceberg release contains `fast_forward_branch`, use it instead.

`ops.audit_runs` is an append-only table with one row per state change of a run: the run id, the state, the cursor, the checkpoint id, the snapshot ids, the check results, the quarantined source transactions and the degraded accounts. It is not a silver table and is written directly.

A reader that needs a consistent view across tables reads the snapshot ids from the latest `complete` run record. The README states this limit openly. Lakekeeper has a multi-table commit endpoint, but PyIceberg has no client for it; using it is a possible extension.

### Blocked runs and quarantine

A blocked source transaction stays in bronze, which is never rewritten. Every later run reads it again and blocks again until a person clears it:

```text
uv run ledgerlake resolve --source-tx <id> --reason <text>
```

The command appends to `ops.resolutions`. Later runs move resolved transactions to quarantine instead of applying them.

A quarantined source transaction is in Postgres but not in silver, so the checks account for it:

- Quarantined transactions are listed in the run record.
- S1 subtracts their lines from the checkpoint’s counts and totals.
- I5, I7 and S2 skip the accounts they touch and report those accounts as degraded.

A degraded account stays degraded. Clearing it means rebuilding silver from bronze, which is out of scope for the MVP and listed in the README’s known limits.

### Checkpoints

Source consistency compares a moving source with a lagging copy, so each run fixes one exact point to compare at.

In one Postgres transaction the run locks `journal_lines` and then `accounts` in `SHARE` mode, reads the line count, the debit and credit totals per currency and every account’s balance, inserts them as one row in `source_checkpoints`, and commits. Writers wait for that moment, so every source transaction is either wholly before or wholly after the checkpoint in commit order.

Debezium captures the checkpoint row like any other change. The run applies source transactions up to and including it and compares silver with the numbers it read in that transaction. There is no watermark and no grace period.

### Incident reports, schema changes and time travel

The incident report is a Markdown file and a JSON file under `reports/incidents/`. It names the failed checks, the offending keys, the branch and snapshot ids to inspect, and the DuckDB query that reproduces each failure.

An Iceberg schema belongs to the table, not to a branch, so a new column is visible on `main` at once. Schema changes to silver are therefore additive and nullable, and are made by a separate `ledgerlake migrate` step, which changes the table’s schema without changing any published row. `init` and `migrate` are the only two writes to a silver table’s `main` outside publish, and neither changes a published row.

Silver supports time travel by snapshot. Rollback is not offered: rolling a table back would leave the cursor pointing past the removed rows, and it would be a write to `main` outside publish. The README says why.

## Invariants and contracts

The gate runs sixteen checks in three groups: row contracts (C), ledger invariants (I) and source consistency (S). Each check is one named SQL file or Pydantic model with its own unit test.

| ID | Check | On failure |
| --- | --- | --- |
| C1 | Row image parses against the table’s contract: required fields, types, enums | Quarantine the source transaction |
| C2 | `amount_minor` is a positive integer; `side` is `DEBIT` or `CREDIT`; `currency` is EUR, USD or JPY | Quarantine the source transaction |
| C3 | Every line references an entry and an account that exist in the run or in published silver | Quarantine the source transaction |
| C4 | No delete on a captured table; no update on a journal table; an account update changes only its three counters | Block the run, severity critical |
| C5 | The source schema matches the contract, or differs only by new nullable columns | Block the run |
| I1 | Each entry’s debits equal its credits, and every line is on an account in the entry’s currency | Block the run |
| I2 | Every entry has at least two lines | Block the run |
| I3 | `business_key` is unique across silver | Block the run |
| I4 | An entry is reversed at most once, and a reversal points to an entry that exists | Block the run |
| I5 | No merchant account has an available balance below zero, computed from its lines | Block the run |
| I6 | Trial balance: across the ledger, debits equal credits per currency | Block the run |
| I7 | Each account’s cached `balance_minor` equals the balance computed from its lines | Block the run |
| I8 | Primary keys are unique in every silver table | Block the run |
| S1 | Line count and debit and credit totals per currency match the checkpoint | Block the run |
| S2 | Each account’s balance computed in the lake equals `balance_minor` in Postgres at the checkpoint | Block the run |
| S3 | Time from the newest applied source commit to the publish is under the freshness target | Warn |

I8 exists because a balanced entry applied twice is still balanced: without it, a duplicate would pass I1, I2 and I6 (F5). I7 checks a rule the source database does not enforce. The freshness target is a configuration value, set during milestone 3.

## Failure scenarios the demo must show

The demo is nine scripted failures, each with an automated test that asserts the expected result. The first five ship in the MVP.

| # | Scenario | Injected by | Expected result | In |
| --- | --- | --- | --- | --- |
| 1 | Events delivered twice | A script produces again messages already in a topic | Bronze holds both copies; silver holds one row | MVP |
| 2 | Writer killed after its commit | Bronze writer stopped at the crash point after the Iceberg commit, then restarted | No duplicate (topic, partition, offset) in bronze; no duplicate rows in silver | MVP |
| 3 | Unbalanced entry in the source | Superuser session with triggers off writes an unbalanced entry | Run blocked, with I1 among the failed checks; `main` unchanged; incident report written. After `resolve`, the next run publishes | MVP |
| 4 | Malformed row | Superuser session with foreign keys off writes a line on an account that does not exist | That source transaction quarantined on C3; the rest of the run published | MVP |
| 5 | Query the past | Time-travel query on `silver.journal_lines` at the snapshot of an earlier run | Balances as they were at that run | MVP |
| 6 | Out-of-order arrival | Lines topic paused while entries flow | Incomplete transactions wait; nothing partial is published | Later |
| 7 | Additive schema change | Migration adds nullable `journal_lines.memo` | Pipeline keeps running; after `migrate` the column appears in silver | Later |
| 8 | Breaking schema change | Migration changes the type of `amount_minor` | Run blocked on C5 | Later |
| 9 | Illegal delete in the source | Superuser session with triggers off deletes a journal line | Run blocked on C4; delete not applied to silver | Later |

`uv run ledgerlake dev demo` starts the stack, runs traffic, then plays scenarios 1 to 5 in order, with `resolve` between 3 and 4, and prints what happened after each. It must finish in a few minutes on a laptop.

## Repo layout and conventions

One repo, one `uv` project, with the source, the lake code and the infrastructure config side by side.

```text
ledgerlake/
  README.md             architecture diagram, demo GIF, quickstart, known limits
  SPEC.md               this document
  CLAUDE.md             conventions for agents
  compose.yaml
  pyproject.toml
  .env.example          host ports and local settings
  docs/adr/             one decision record per choice
  docs/checkins/        one note per milestone, and the template
  docs/learning/        one study note per component
  docs/review/          the spec review's inputs
  source/schema/        the source contract as SQL files
  source/seeder/        concurrent traffic and fault injection
  lake/bronze/          Kafka consumer and Iceberg writer
  lake/applier/         assembly, contracts, branch writes, publish
  lake/audit/           checks as SQL files, gate, incident report
  lake/cli.py           the ledgerlake command
  infra/                Debezium, Kafka, Lakekeeper and Silo config
  reports/incidents/    written by blocked runs; not committed
  tests/integration/    compose-backed end-to-end tests
  tests/scenarios/      one test per failure scenario
  tests/verification/   tests written by the verifier agent
  .github/workflows/    ci.yaml
```

Conventions for every agent and every commit:

- This spec is the source of truth. A change in behavior starts with a change to `SPEC.md`.
- A decision that fills a gap in the spec gets a short record in `docs/adr/`.
- No task is done until `uv run ledgerlake dev lint` and `uv run ledgerlake dev test` pass.
- Type hints everywhere, mypy in strict mode.
- No floats in any money path. A test scans the money modules for `float`.
- Every container image is pinned by version tag, never `latest`.
- Small commits, one concern each, conventional commit messages.
- A separate verifier agent checks each milestone against its acceptance criteria and writes no feature code. Its definition is `.claude/agents/verifier.md`.
- Each milestone ends with a check-in note written from `docs/checkins/TEMPLATE.md`.
- Each component gets a study note in `docs/learning/`: what it does, why it is built this way, and the questions an interviewer is likely to ask.

## Testing and CI

Tests run at five layers, and the two slowest layers run the real compose stack.

| Layer | Covers | Tools |
| --- | --- | --- |
| Unit | Money math, row contracts, each check’s SQL against small fixtures, assembly of source transactions from recorded events | pytest, in-memory DuckDB |
| Property | Any reordering across topics and any repetition of a recorded event stream gives the same silver rows; random seeder traffic keeps I1, I5, I6 and I7 true | Hypothesis |
| Source integration | The schema and the seeder against a real Postgres: the database rejects each bypass, and concurrent connections never deadlock or overdraw | testcontainers |
| End to end | A change in Postgres appears in published silver | Docker Compose |
| Scenario | One test per failure scenario in the demo | Docker Compose |

Crash tests stop the process at a named crash point in the code, switched on by an environment variable, so they are deterministic and need no timing. No test uses a sleep or a retry loop to get past a race.

The journal tables cannot be emptied, so every test that writes to the source gets a fresh database.

GitHub Actions runs three jobs on every pull request and on `main`: lint and types, then unit, property and source integration tests, then end-to-end and scenario tests. The README shows a badge for each job.

## Milestones and acceptance criteria

The MVP is milestones 0 to 4, built in order. Work inside a milestone can run in parallel where the table below allows it; the next milestone starts only when the verifier signs off.

- **Milestone 0, spike.** Done when:
  - a row inserted in Postgres is readable from an Iceberg table in DuckDB;
  - PyIceberg has written to a branch and the publish step has moved `main` to it against Lakekeeper;
  - a deliberate publish conflict was provoked and rejected;
  - Debezium was killed in the middle of a source transaction and its event counts were checked afterwards;
  - every image version is pinned;
  - ADR-0001 answers each open question below with a command and its real output.
- **Milestone 1, source schema and seeder.** Done when:
  - the schema applies to a fresh Postgres in the setup order;
  - direct-SQL tests show the database rejects an unbalanced entry, an entry with one line, and an update or a delete of a journal row;
  - the seeder writes all four entry types from several connections without a deadlock or a negative available balance;
  - the three Postgres fault injections exist;
  - CI runs lint and tests on every push.
- **Milestone 2, walking skeleton.** Done when:
  - journal lines flow from the seeder to published `silver.journal_lines` under `uv run ledgerlake dev up`;
  - the run already has the branch, audit and publish steps, with two checks, I1 and I8;
  - an end-to-end test proves it in CI;
  - scenario 2 passes;
  - two writers started on the same offsets leave no duplicate (topic, partition, offset).
- **Milestone 3, audit gate.** Done when:
  - all sixteen checks have tests;
  - the checkpoint, quarantine, `resolve` and the incident report work;
  - tests kill the run after each publish commit and before the `complete` record, and the next run ends with no duplicate and no missing row;
  - scenarios 1, 3 and 4 pass.
- **Milestone 4, demo and README.** Done when:
  - `uv run ledgerlake dev demo` plays scenarios 1 to 5 on a clean clone;
  - scenario 5 passes;
  - the README has the diagram, a demo GIF, a quickstart that works in PowerShell and the known limits;
  - every component has its ADRs and study note.
- **Milestone 5, hardening, after the MVP.** Scenarios 6 to 9, a row-count check against recent runs, and snapshot expiry with compaction.

What may run in parallel inside a milestone:

| Milestone | Can run in parallel | Must be in order |
| --- | --- | --- |
| 0, spike | Nothing. One person should be able to follow it | Compose, then CDC, then bronze, then branch and publish |
| 1, source | CI and lint setup; the seeder, once the schema is merged | Schema first |
| 2, skeleton | Bronze writer; applier assembly against recorded events | The envelope and run-record schemas first; the end-to-end test last |
| 3, gate | Contracts C1 to C5; invariants; incident report | Checkpoint before S1 and S2; `resolve` last |
| 4, demo | README and study notes; demo command | GIF last |

## Open questions for the spike

Eleven questions decide details of the design. The ones that could stop the project have a fallback.

- [ ] Does PyIceberg `upsert` accept a `branch` argument in the pinned version?

  The review found it in the 0.12.0 source. Fallback: merge in DuckDB in memory and write the result to the branch.
- [ ] Do snapshot properties set on a PyIceberg append survive through Lakekeeper?

  Fallback: on start, the bronze writer reads the highest `offset` per partition from the bronze table itself.
- [ ] Does Debezium Server deliver the transaction topic through its Kafka sink?

  Fallback: run Debezium on Kafka Connect.
- [ ] Are the per-table event counts in the END marker usable, and do they stay right when Debezium is killed in the middle of a source transaction?

  Fallback: treat an entry as complete when its header row is in bronze and a later LSN has been seen on the lines topic.
- [ ] Does the publish step reject a conflict?

  Two runs branch from the same `main`; the second publish must fail on the ancestor check or at the catalog.
- [ ] Does an empty append create a first snapshot through Lakekeeper?

  `init` relies on it. Fallback: `init` appends a first batch that is not empty, such as the platform accounts.
- [ ] Can DuckDB read a snapshot that exists only on a branch, by snapshot id?

  Fallback, and the current assumption: audit queries run over PyIceberg Arrow scans by snapshot id.
- [ ] With the slot created before the first write and `snapshot.mode=no_data`, does Debezium capture every row, including rows written under `session_replication_role = replica`?

  Fallback for the second part: inject faults by dropping and re-creating the trigger inside the fault transaction.
- [ ] Which role can take the checkpoint’s `SHARE` locks, given the journal’s triggers and grants?

  This decides whether the run connects as `ledger_owner` or gets a role of its own.
- [ ] How is DuckDB’s Iceberg extension pinned?

  It is downloaded separately from the Python package.
- [ ] How much memory does the full stack need, and how long does it take to start?

  This sets whether end-to-end tests fit on a standard GitHub Actions runner, and whether other containers on the owner’s machine must be stopped.

## Out of scope for the MVP

These are left out on purpose, and the README lists them as possible extensions:

- A ledger service: an API, request idempotency, a transactional outbox and authentication. `payment-ledger-recon` covers that side.
- A compose profile that captures from the database of `payment-ledger-recon`, so that the two repositories form one system. It needs an initial snapshot of existing data, which the MVP does not support.
- Rebuilding silver from bronze, which is what would clear a degraded account.
- Publishing three tables in one catalog commit.
- An orchestrator such as Dagster or Airflow. The CLI is enough.
- dbt models and a gold layer. The README shows example queries instead.
- A stream processor, Grafana dashboards and Prometheus metrics.
- An MCP server that lets an agent read audit runs and incident reports.
- Multiple tenants, currency conversion and holds on balances.
- Kubernetes, cloud deployment and load benchmarks.
