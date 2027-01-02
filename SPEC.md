# Ledger-to-lakehouse: project spec

Spec version 0.14 · 2027-01-02 · this file is the source of truth for the repo

Version 0.2 applied the first spec review (`docs/checkins/M0-spec-review.md`, findings F1 to F20). Version 0.3 applied the second (`docs/checkins/M0-spec-review-2.md`, findings F21 to F35). The owner's answers to both are in `docs/checkins/M0-spec-review-answers.md`. Version 0.4 applies the results of the spike, which are recorded in ADR-0001 and `docs/checkins/M0.md`. Version 0.5 applies milestone 1 (`docs/checkins/M1.md` and `M1-answers.md`): the balance check has a fixed `search_path`, and "Source contract" says for which roles the database's rules hold. Version 0.6 fills gaps that milestone 2 found: when a lost slot may not be created again, how the bronze writer reaches object storage, which run states milestone 2 writes, and which changes it refuses. Version 0.7 adds the command `ledgerlake query`, from `docs/checkins/M2-answers.md`. Version 0.8 fills gaps that milestone 3a found: which unfinished publish a run recovers, how a publish is closed exactly once, where C5 runs and what it covers, and that every run applies at least its own checkpoint. Version 0.9 fills gaps that milestone 3b found: C4 runs before the row contracts and before anything is written, how a changed row counts in a quarantined transaction, what `resolve` refuses, which failures it can clear, and the command `dev fault`. No acceptance criterion changed in any of the four. Version 0.10 adds the option `--yes` to `resolve`, from `docs/checkins/M3b-answers.md`. Version 0.11 fills gaps that milestone 4 found: `ledgerlake query` cannot write, what `resolve` shows, and how the demo is played and checked. No acceptance criterion changed. Version 0.12 applies `docs/checkins/M4-answers.md`: the README names the companion repository without a link, and the repository has a licence. Version 0.13 prepares milestone 5, with the findings F36 to F45 of its review (`docs/checkins/M5-spec-review.md`) applied, except the switch in the bronze writer that F36 proposes; the owner's answers are in `docs/checkins/M5-spec-review-answers.md`. It gives the milestone its acceptance criteria and splits it in two, tells apart two source transactions with the same id, adds `ledgerlake status`, defines `ledgerlake migrate`, and moves snapshot expiry and compaction out of scope. No criterion of an earlier milestone changes. Version 0.14 settles a contradiction that the verifier of milestone 5a found (`docs/checkins/M5.md`): a run that stops because of a reused transaction id has already done run step 1, like every run, so the criterion now says what such a run leaves unchanged and no longer that it writes nothing. The owner chose this wording over a change of the order in the run.

## Summary and goals

Ledgerlake (working name) captures every change of a small double-entry ledger into an Iceberg lakehouse. No batch reaches the published tables until it passes contract, ledger-math and source-consistency checks. The whole system runs on one machine with `uv run ledgerlake dev demo` and no cloud account.

The repo has to work for three readers:

- **Recruiter, 30 seconds.** The top of the README shows the architecture diagram, a demo GIF and green CI badges.
- **Data platform interviewer.** CDC with exactly-once landing, write-audit-publish on Iceberg branches, quarantine, time travel and schema evolution.
- **Backend interviewer in payments.** Served by the companion repository `payment-ledger-recon`, whose ledger data model is this project's source. The README names it, without a link as long as that repository is private.

Decisions already made:

- Python 3.13 for every component we write.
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
| Source database | Postgres 18.7, with `wal_level=logical` | Transactions, constraints and logical replication in one place. The design needs version 17 or later, for the `MAINTAIN` privilege of the run’s role |
| Change capture | Debezium Server with the Postgres connector | Open source, and one container without a Kafka Connect cluster. Redpanda Connect’s [`postgres_cdc` input](https://docs.redpanda.com/redpanda-connect/components/inputs/pg_stream) and [`iceberg` output](https://docs.redpanda.com/redpanda-connect/components/outputs/iceberg) need an enterprise license |
| Event log | Apache Kafka, single KRaft node, `apache/kafka-native` image | Apache-2.0, and a native binary, so Debezium stays the only JVM process. The image is documented for development and testing, which is what this is |
| Object storage | Silo (`pgsty/silo`), a maintained MinIO fork | AGPL-3.0, S3 API, and a store Lakekeeper tests against. Fallback: SeaweedFS (Apache-2.0) |
| Iceberg catalog | [Lakekeeper](https://github.com/lakekeeper/lakekeeper) | Apache-licensed REST catalog |
| Table writes | [PyIceberg](https://py.iceberg.apache.org/api/) | Appends and upserts to a branch and creates branches. No released version moves `main` to a branch, so publishing is our own step |
| Row contracts | Pydantic 2 | One model per captured table |
| Checks and queries | DuckDB | SQL over Arrow scans for the audit; reads published tables through the catalog |
| Tooling | uv, ruff, mypy strict, pytest, Hypothesis, testcontainers | Fast feedback for agents and reviewers |
| CI | GitHub Actions | Free for public repos; badges on the README |

Redpanda and MinIO, named in spec 0.1, were replaced for the reasons in findings F1 and F2. The evidence for every row is in the tooling tables of the two reviews, and the spike then ran each component. ADR-0001 records the exact pinned versions, the image digests and the output.

PyIceberg owns every write to Iceberg. DuckDB’s [`MERGE INTO` on Iceberg](https://duckdb.org/docs/2.0/core_extensions/iceberg/writing_to_iceberg.html) is not used; it is merge-on-read only and its docs show no branch syntax.

`ledgerlake query` attaches the catalog read-only and runs one `SELECT`, which may call only the table functions on a short list. DuckDB’s extension can otherwise insert, update and delete, and that would be a write to a silver table’s `main` outside the publish step. The read-only attachment alone is not enough: a second statement could attach the catalog again without it, and one table function, `iceberg_rewrite_data_files`, commits in spite of it.

The audit reads a branch through a PyIceberg scan by snapshot id and hands the result to DuckDB as Arrow. The spike showed that DuckDB can also read a branch-only snapshot through the catalog, but the scan keeps the gate independent of DuckDB’s `iceberg` extension. That extension is needed only to read published tables through the catalog, and it has no version that can be requested. It is pinned by checksum instead:

- The SHA-256 checksums of the `iceberg`, `httpfs` and `avro` extension files are committed per platform under `infra/`.
- `ledgerlake init` installs the three extensions, compares each file with its checksum and stops on a mismatch.
- Project code switches DuckDB’s automatic install and load off, so nothing is downloaded in the middle of a run.
- CI caches the files. No binaries are committed.

The code splits into four Python packages in one repo: `source` (the schema and the seeder), `lake.bronze`, `lake.applier` and `lake.audit`. A single CLI, `ledgerlake`, runs every lake step and every developer command. All commands work the same in PowerShell and on Linux; there is no `Makefile`.

| Command | Does |
| --- | --- |
| `uv run ledgerlake dev up` | Starts the stack and sets it up in the order given below |
| `uv run ledgerlake dev seed` | Writes traffic to the source |
| `uv run ledgerlake dev fault` | Writes one of the faults under "Seeder" to the source, or sends messages to Kafka again |
| `uv run ledgerlake dev down` | Stops the stack and deletes all its volumes together |
| `uv run ledgerlake dev demo` | Starts the stack, seeds traffic and plays the failure scenarios: 1 to 5 in the MVP, all nine from milestone 5b |
| `uv run ledgerlake dev test` | Runs every test layer. `--fast` leaves out the two compose-backed layers and every other test that needs the stack |
| `uv run ledgerlake dev lint` | Runs ruff and mypy |
| `uv run ledgerlake init` | Creates the lake tables |
| `uv run ledgerlake run` | One applier and audit run |
| `uv run ledgerlake resolve` | Shows a source transaction that blocks every run. With `--yes`, clears it |
| `uv run ledgerlake migrate` | Adds to silver the columns that the contract declares and silver does not have yet. Built in milestone 5b |
| `uv run ledgerlake status` | Says how old the published data is, and whether the latest `complete` run brought an unusual number of lines. It writes nothing. Built in milestone 5b |
| `uv run ledgerlake query` | Runs one SQL query on the published tables and prints the result. It cannot write. `python -m lake.query`, which the incident reports use, is the same |

`dev up` does the following, and skips a step whose result already exists, so it can be run again after a stop:

1. Start Postgres, Kafka, Silo and Lakekeeper. A one-shot container first gives Kafka’s data volume to the broker’s user: the image runs as a non-root user and has no data directory, so the volume would otherwise belong to root.
2. Create the roles, then apply the source schema as `ledger_owner`.
3. Create the publication and the logical replication slot. If the slot is missing but the source already has rows, stop: the slot was lost, and a new one would skip every change that Debezium had not read. The way out is `dev down`.
4. Create the five topics, one per captured table and one for transaction markers, with one partition each. Automatic topic creation is switched off.
5. Run `ledgerlake init`.
6. Insert the platform accounts. This step refuses to run if the slot does not exist.
7. Start Debezium and the bronze writer. This step refuses to run unless the slot named in Debezium’s configuration exists. Debezium would otherwise create the slot itself at the current position, and every earlier row would be lost without an error (ADR-0001).

The slot exists before the first row is written, so the change stream holds every row and Debezium needs no initial snapshot. `dev up` starts no traffic; `dev seed` does, and `dev demo` calls it.

`dev down` always deletes every volume. If Kafka’s volume were reset and bronze’s were not, the offsets stored in bronze would point at different events.

Nothing runs on a schedule. The bronze writer runs continuously; a run starts only when the demo or a person calls it.

The bronze writer is a container built from this repository. It shares the network namespace of the Silo container, because the S3 client inside PyArrow resolves every `*.localhost` name to loopback without asking DNS (ADR-0005). Docker starts it again after a failure, at most five times in a row, so a permanent fault stays visible as a stopped container.

Host ports are settings in `.env`, with defaults in `.env.example`. Three rules apply to them:

- Ports are published on `127.0.0.1` only. The stack has local-only passwords and a catalog without authentication.
- Clients on the host connect to `127.0.0.1`, not to `localhost`, which resolves to IPv6 first on Windows.
- Lakekeeper hands one S3 address to every client, so that address must be the same from the host and from inside the compose network. It is `http://silo.localhost:<port>`: a network alias of the Silo container inside the network, and loopback on the host. Silo therefore listens on the same port inside its container as outside.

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
- Currencies are EUR, USD and JPY, with no conversion. Every line of an entry is on an account in the entry’s currency, so a line’s currency is its entry’s currency.
- Account codes are `PROCESSOR_RECEIVABLE`, `BANK_CASH`, `FEE_REVENUE` and `SUSPENSE` for the platform’s own accounts, one per currency, and `MERCHANT_PAYABLE`, one per merchant and currency. Only a merchant account may not go negative.
- An account’s available balance is `balance_minor - held_minor`. `held_minor` is part of the contract, but the seeder places no holds, so it stays zero in the MVP.

The database enforces these rules for every role that cannot change the schema, including SQL that bypasses the seeder. That covers `ledger_app`, `ledger_run` and `ledger_cdc`. The owner of the tables and a superuser can defeat any trigger, for example by replacing its function or by adding a child table of `journal_lines`, so for them the rules are a guard against mistakes and not a barrier. The fault sessions use exactly that, openly, with `session_replication_role = replica`.

- **Balanced entries.** Deferred constraint triggers on entries and lines reject a commit unless the entry has at least two lines, equal debits and credits, and one currency.
- **Append-only journal.** Triggers reject `UPDATE`, `DELETE` and `TRUNCATE` on the journal tables for every role, and the seeder’s role has no such grant.
- **Constraints.** `amount_minor > 0`, unique `business_key`, unique `reverses_entry_id`, and a non-negative available balance on merchant accounts.

The database does not enforce that `balance_minor` equals the lines. A balanced entry inserted without the matching counter updates commits. The lake checks this (I7 and S2).

Roles:

| Role | Used by | May |
| --- | --- | --- |
| `ledger_owner` | Schema setup | Owns the objects, applies the schema, creates the publication |
| `ledger_app` | The seeder | Select and insert; update only the three counters of `accounts` |
| `ledger_cdc` | Debezium | Replicate |
| `ledger_run` | `ledgerlake run` | Select on the source tables; `MAINTAIN` on the three ledger tables, which allows the checkpoint’s locks; insert on `source_checkpoints` |

`ledger_run` needs `SELECT` on every captured table for a second reason: `information_schema.columns` shows only columns the current role has a privilege on, so a missing grant would look like a missing column to the schema check.

The schema is an adapted copy of `V3__ledger.sql` from `payment-ledger-recon` at commit `e9be5fc`; the snapshot is in `docs/review/recon-schema/`. The differences are the role names, the `ledger_run` role, the separate step for the platform accounts, the `source_checkpoints` table, `REPLICA IDENTITY FULL` on the captured tables, and a fixed `search_path` on the balance check's function. Without the last one, a session could hide an unbalanced entry from the check behind a temporary table of the same name (found by the verifier in milestone 1). Ledgerlake does not follow later changes to that project.

## Seeder

The seeder writes realistic traffic from several connections at once and, on request, deliberately broken data.

How an entry is written, in one database transaction:

1. Lock the `accounts` rows of every account involved with `SELECT ... ORDER BY id FOR UPDATE`. The ascending order prevents deadlocks between connections.
2. Check the available balance of each merchant account the entry lowers. If it is not enough, roll back and skip the entry.
3. Insert the entry with `ON CONFLICT (business_key) DO NOTHING`. If the key already exists, roll back: the entry was written before.
4. Insert the lines.
5. Update `balance_minor` and `version` of each account.
6. Commit. The deferred triggers reject the commit if the entry is not balanced.

Every writer to the ledger tables touches them in this order: entry, then lines, then counters. The checkpoint takes its table locks in the same order, which is what rules out a deadlock between the two.

The seeder generates entry ids and `created_at` values itself, as a service would. It opens a merchant’s account in its own transaction before the first entry that uses it.

| Entry type | Lines |
| --- | --- |
| `CAPTURE` | Debit `PROCESSOR_RECEIVABLE`; credit `MERCHANT_PAYABLE` and `FEE_REVENUE` |
| `SETTLEMENT` | Debit `BANK_CASH`; credit `PROCESSOR_RECEIVABLE` |
| `PAYOUT` | Debit `MERCHANT_PAYABLE`; credit `BANK_CASH` |
| `REVERSAL` | The mirrored lines of an earlier entry, with `reverses_entry_id` set |

A reversal’s `business_key` is `reversal:<entry id>`, so two connections that reverse the same entry meet on the key and one of them stops at step 3.

Traffic comes from several connections, four by default, each writing in its own transactions. Interleaved source transactions are what make assembly, commit order and the checkpoint worth testing. The seeder takes a random seed, so a run of traffic can be repeated.

Faults are injected upstream of bronze, never into it. Scenarios 2 and 6 change how the bronze writer runs and nothing that it writes.

In Postgres:

| Fault | Written by | Shape |
| --- | --- | --- |
| Unbalanced entry | Superuser session with `session_replication_role = replica` | Debits and credits differ. The counters are updated to match the lines |
| Line on a missing account | The same kind of session | A balanced entry with one line on account id `-1` and one on a fault merchant’s account, whose counter is updated |
| Missing counter updates | `ledger_app`, an ordinary session | A balanced entry whose account counters are not updated. The database accepts it |
| Delete of a journal line | Superuser session, as above | A balanced entry between two fault merchants, written like any other, and then a second transaction that deletes one of its lines and nothing else. `dev fault` writes both, one after the other |
| New nullable column | `ledger_owner` for the column, `ledger_app` for the entry | Adds `journal_lines.memo` if it is not there, then writes a balanced entry between two fault merchants, with a memo on each line |
| Changed column type | `ledger_owner` for the type, `ledger_app` for the entry | Opens and funds two fault merchants, changes `journal_lines.amount_minor` to `numeric(20,2)`, and then writes a balanced entry between the two, with whole amounts. The funding comes first, because it touches platform accounts. A second command puts `bigint` back |

The first three are part of the MVP. The delete and the changed type are built in milestone 5a, the new column in 5b. Their names in `dev fault` are `delete-line`, `change-type` with `restore-type`, and `new-column`.

`session_replication_role = replica` turns off triggers and foreign keys, so Debezium captures a real source transaction with real markers. It does not turn off `CHECK` or `UNIQUE` constraints.

In Kafka: a script produces again, byte for byte, messages that are already in a topic.

Rules for faults:

- They use merchant accounts created and funded for the purpose, so the platform accounts stay fully checked.
- They write in the same order as the seeder: entry, lines, counters.
- The seeder never reverses an injected entry.

## CDC and bronze layer

Bronze is an append-only Iceberg table of raw change events, written exactly once and never blocked by the audit gate.

Change capture:

- Debezium Server captures `accounts`, `journal_entries`, `journal_lines` and `source_checkpoints`. It runs with `snapshot.mode=no_data` and streams from the slot created during setup. A snapshot-read event in bronze blocks the run.
- Each table gets its own Kafka topic. Debezium’s transaction metadata is switched on, so a separate transaction topic carries a BEGIN and an END marker for each source transaction, and the END marker carries the event count per table. Every topic has one partition.
- The captured tables have `REPLICA IDENTITY FULL`, so the `before` image of an update is complete. `tombstones.on.delete` is off.
- One journal entry is one source transaction in the stream: one insert on `journal_entries`, its inserts on `journal_lines`, and one update on `accounts` for each account it touches.

Five Debezium settings are set explicitly, because their defaults are wrong for this design (F25; the last one is added in milestone 5a):

| Setting | Value | Why |
| --- | --- | --- |
| `plugin.name` | `pgoutput` | The default plugin is not in stock Postgres. The slot is created with the same plugin |
| `slot.name` | The slot created in setup | The default name would make Debezium create a second slot at the current position |
| `publication.autocreate.mode` | `disabled` | A wrong publication name stops the connector instead of creating a publication for all tables |
| `skipped.operations` | `none` | By default truncates are dropped, and a truncate would then never reach bronze |
| `decimal.handling.mode` | `string` | No captured column is a decimal, until somebody changes the type of `amount_minor`. An entry written in that time goes to quarantine on C2 later, and S1 has to take its amount off the checkpoint’s. As text, such as `100.00`, S1 can read it: DuckDB’s cast to an integer takes it as 100. By default it arrives as encoded bytes, which S1 cannot read. Every later run would then be blocked, and `resolve` could not help |

Bronze table `bronze.cdc_events` has one fixed envelope schema for every source table:

| Column | Holds |
| --- | --- |
| `source_table`, `op` | Which table changed and how: create, update, delete, truncate or snapshot read |
| `lsn`, `source_tx_id`, `source_ts` | Position and time of the change in Postgres |
| `topic`, `partition`, `offset` | Position of the event in Kafka |
| `key`, `before`, `after` | Row key and row images as JSON strings |
| `batch_id`, `ingested_at` | Which bronze commit wrote the row, and when |

Markers are stored in the same table, with `source_table = '_transaction'` and the marker JSON in `after`. Debezium’s marker id is the Postgres transaction id, a colon and an LSN:

- `source_tx_id` holds only the transaction id. The LSN part differs between the events of one transaction, so the full id cannot be used to group them.
- `lsn` holds the number after the colon. On an END marker it is the position just past the commit record, so it rises in commit order.

Keeping row images as JSON makes bronze immune to source schema changes. Typed columns appear only in silver.

The bronze writer is a Python Kafka consumer that commits in micro-batches:

- It assigns itself all partitions and does not join a consumer group, so there is no rebalance.
- Each Iceberg commit stores the next offset of every partition in its snapshot properties, carried forward when a partition had no new events. Data and offsets therefore commit atomically.
- On start, the writer reads the offsets from the latest bronze snapshot and seeks there. If that snapshot has no offsets, the writer starts at the beginning only when the table is empty; otherwise it exits.
- It sets `auto.offset.reset=error` and exits if a stored offset is out of range. The default would jump to the end of the topic and skip the gap silently.
- `bronze.cdc_events` has `commit.retry.num-retries = 0`. PyIceberg otherwise retries a conflicting append, which would let a second writer with stale table state append the same offsets again. With no retries that writer fails and exits.
- After any commit error, including a lost response, the process exits. The restart reads the offsets from the table.
- The catalog’s credentials for object storage expire after an hour. Before that, the writer loads the table again and takes only the new credentials, never the newer metadata: refreshed metadata would let a second writer commit the same offsets (ADR-0006).
- Only the bronze writer appends to bronze.

Topics keep events for ever (`retention.ms=-1`); `dev down` is what removes them. With Kafka’s default of seven days, a writer that was stopped for longer would find its offsets gone.

"No duplicate in bronze" means no duplicate (topic, partition, offset). Bronze can hold two rows for one source change when Debezium sends it twice; the applier removes those.

## Applier and audit gate

Silver tables change only when a run writes to an isolated branch, passes every check, and moves `main` forward to it. A failed run leaves `main` exactly as it was.

Only one run is active at a time. A run holds a Postgres advisory lock in the source database, on one connection, for its whole length. The lock is released if the process dies or the connection drops, which is why the run checks it again before publishing. A run that cannot get the lock refuses at once: it exits non-zero, writes no run record and changes nothing.

`ledgerlake init` creates the lake tables and commits one empty snapshot to `main` of each silver table, because a branch needs a snapshot to start from. It also installs and verifies the DuckDB extensions. It sets `commit.retry.num-retries = 0` on the silver tables too, so no write to a branch is silently moved onto newer metadata.

One run of `ledgerlake run`:

1. **Recover.** If a `publishing` record has no later record of the same run, finish that publish first, skipping each table whose `main` is already the target. Then drop every `audit_*` branch. The rule looks at that run’s own records and not at the newest record of all, because a run that lost its lock can append `blocked` after another run’s `publishing`.
2. **Checkpoint.** Write a checkpoint in the source, which includes the source schema check C5 (see "Checkpoints"). Then wait until its source transaction and every earlier one are complete in bronze. If that does not happen within the configured time (`ledgerlake run --checkpoint-timeout`, 120 seconds by default), the run fails: it exits non-zero without a run record, and `main` is untouched. The same time limits the wait for each of the checkpoint’s table locks. Then check the advisory lock, because this wait is the longest part of a run: a run that has lost it appends `blocked` and writes nothing to the silver tables.
3. **Read.** The run’s cursor is a single number: the `lsn` of the END marker of the last applied source transaction, taken from the latest `complete` run record. Take the END markers with a higher `lsn`, in that order, up to and including the checkpoint’s. An event belongs to the first END marker with its transaction id whose `lsn` is not below the event’s own. The id alone is not enough: Postgres uses its ids again after 2^32 transactions, and bronze then holds an older source transaction with the same id. For this, the run also reads the END markers at or below the cursor that have one of the ids it takes. What `resolve` shows and the queries in the incident report use the same rule (built in milestone 5a). Two END markers with one id above the cursor would need 2^32 transactions between two runs. The run then stops with an error and leaves no run record, because the checks and the report take an id for one transaction.
4. **Assemble.** A source transaction is complete when bronze holds as many distinct (table, primary key, LSN) events that belong to its END marker as that marker counts. Apply the longest unbroken sequence of complete transactions from the cursor and stop at the first incomplete one. Source transactions are therefore applied whole and in commit order, and a marker that arrives twice is skipped because its `lsn` is not above the cursor.
5. **Deduplicate.** Drop repeated events by source table, primary key and LSN. For `accounts`, keep only the newest image per primary key, because an upsert rejects two rows with one key. Checks on individual changes read the full event list.
6. **Validate rows.** In this order:
   - Set aside the source transactions cleared with `resolve`.
   - Run C4 on the rest. If it fails, the run is blocked here: silver has no way to hold such a change, so nothing is written. C4 comes before the row contracts, because an illegal change must not disappear into quarantine behind a malformed row of the same source transaction.
   - Parse each row image against its Pydantic contract and run C1 to C3, in commit order. If any row of a source transaction fails, the whole source transaction is quarantined and none of its events is applied.
   - Write the events of every quarantined and every resolved source transaction to `quarantine.rejected_events`, with the run id and a reason.
7. **Write.** Create a branch `audit_<run_id>` on each silver table from the head of `main`. Append entries and lines; upsert accounts. The run writes the columns that the silver table has, so a declared column is left out until `migrate` has added it. If the source has that column already, the run says that it left it out, names `ledgerlake migrate`, and goes on. The run never writes to a branch it did not just create: PyIceberg starts a parentless snapshot for a missing branch, and publishing that would replace the table.
8. **Audit.** Run I7 against the run’s events, and every other invariant and source-consistency check against the branch snapshots, with DuckDB. Every check runs, also when an earlier one has failed.
9. **Publish or block.** On a pass, publish as described below. On a fail, keep the branches for inspection, write an incident report, append a run record in state `blocked`, and exit non-zero.

A run always has something to apply, if only its own checkpoint. When nothing else changed, the three tables keep their snapshots, the checks still compare them with the source, and the cursor moves past the checkpoint. That comparison is how a run notices that changes were lost on the way.

A snapshot-read event in bronze blocks the run too. It belongs to no source transaction, so no check can name one and `resolve` cannot clear it: capture itself is set up wrongly.

Silver tables are `silver.accounts`, `silver.journal_entries` and `silver.journal_lines`.

### Publishing

Iceberg branches are per table, so publishing three tables is three commits, not one. The publish step makes an interrupted publish finishable, and checks everything it can before it leaves a record that a later run would have to finish:

1. Check that the advisory lock is still held on the run’s own connection, and that `main` of each of the three tables is an ancestor of its target snapshot. If either fails, append a run record in state `blocked` with the reason, and stop.
2. Append a run record in state `publishing`, with the cursor and the three target snapshot ids.
3. For each table, in a fixed order: load the table once; stop unless `main`’s snapshot is an ancestor of the target; set `main` to the target in one commit made from that same loaded metadata. The catalog rejects the commit if `main` moved after the load.
4. Append a run record in state `complete`: a copy of the `publishing` record, and only if no later record of that run exists. A run that lost its lock in the middle of step 3 may find that another run has already finished its publish. A second `complete` record would then move the cursor back.

If the catalog rejects the first table, nothing has moved: append `blocked` and stop. If it rejects a later table, stop and leave the `publishing` record. Some tables have moved, later runs will stop at the same place, and a person has to look. This cannot happen while the lock holds, and the MVP has no command for it.

The ancestor check is ours because PyIceberg 0.12.0 has no `fast_forward_branch`, and its `set_current_snapshot` does not check ancestry: it would let a stale run replace rows that another run published (F3). When a PyIceberg release contains `fast_forward_branch`, use it instead.

`ops.audit_runs` is an append-only table with one row per state change of a run. It is not a silver table and is written directly. Each row has:

- `seq`, one higher than the highest before it. "Newest" and "latest" run record mean the highest `seq`;
- the run id, the state (`publishing`, `complete` or `blocked`) and, for `blocked`, the reason;
- the cursor, the checkpoint id and the three snapshot ids;
- the check results, the quarantined source transactions and the degraded accounts;
- the commit time of the checkpoint and the time of the record.

A reader that needs a consistent view across tables reads the snapshot ids from the latest `complete` run record.

### Blocked runs and quarantine

A blocked source transaction stays in bronze, which is never rewritten. Every later run reads it again and blocks again until a person clears it:

```text
uv run ledgerlake resolve --source-tx <id> --reason <text> --yes
```

The command appends to `ops.resolutions`. Later runs move resolved transactions to quarantine instead of applying them.

- It refuses a transaction id that has no END marker in bronze above the cursor, so a mistyped id cannot quarantine some later transaction. The resolution stores the marker’s `lsn` next to the id, because Postgres uses its transaction ids again after 2^32 transactions.
- It holds the run’s advisory lock while it looks and writes, so no run can move the cursor in between. If a run is active, it refuses.
- It refuses while a publish is unfinished: that publish may hold the transaction. The next `ledgerlake run` finishes it.
- Without `--yes` it shows what the transaction holds, with its amounts and balances, writes nothing, and names the command that would. It refuses in the same cases as with `--yes`. A resolution cannot be taken back, and a mistyped id can be the id of another transaction that is waiting. The command in the incident report comes without `--yes`, so that a person sees the transaction first.

The incident report says for each failed check whether `resolve` can clear it, and names the source transactions to resolve:

| Failed check | Can `resolve` clear it? |
| --- | --- |
| C4 | Yes, with two exceptions, which S1 could not account for afterwards: a truncate, because it has no row images, and a journal entry that was deleted without all of its lines or whose currency was changed |
| C5 | No. The source schema has to be put back, or the contract changed |
| I1 to I7 | Yes, if the offending rows come from source transactions of this run, and I8 has passed |
| I8 | No, and then no other check either. The source enforces its primary keys, so a repeated key means that the pipeline applied a row twice |
| S1, S2 | Only together with a failing C or I check that `resolve` can clear. A failure of S1 or S2 with no failing C or I check is a fault in the pipeline, not in the data, and `resolve` does not apply |

A quarantined source transaction is in Postgres but not in silver, so the checks account for it:

- The **quarantined set** of a run is every source transaction quarantined by an earlier `complete` run, plus those quarantined by this run. Rows in `quarantine.rejected_events` from runs that did not complete are ignored.
- S1 expects silver to equal the checkpoint minus the net effect of that set: an inserted line counts plus one and its amount, a deleted line minus one and its amount. A changed line counts as both, its old image deleted and its new one inserted.
- I5 and S2 skip the accounts that the set touches, through a line or through the account’s own row. The run record names those accounts as degraded. One thing S2 still asks of them: an account that the source has and silver lacks fails S2, unless its opening is in quarantine. Otherwise change capture has lost the opening, and the entries on the account, which fail C3, would hide that.

A degraded account stays degraded. Clearing it means rebuilding silver from bronze, which is out of scope for the MVP.

### Checkpoints

Source consistency compares a moving source with a lagging copy, so each run fixes one exact point to compare at. The run does this in one Postgres transaction, as `ledger_run`:

1. `LOCK TABLE journal_entries, journal_lines, accounts IN SHARE MODE`, as the first statement. The order is the order in which every writer touches these tables.
2. Compare `information_schema.columns` with the contract (C5), for all four captured tables. This is a SQL file like the other checks, but it runs in Postgres. A new nullable column passes. A column that the contract declares as added later may be missing, and if it is there it must have the declared type and be nullable. Anything else rolls the transaction back and blocks the run before any row is read. The locks keep the schema from changing until the checkpoint is written.
3. Read the line count, the debit and credit totals per currency and every account’s `balance_minor`.
4. Insert them as one row in `source_checkpoints`, and commit.

Writers wait for that moment, so every source transaction is either wholly before or wholly after the checkpoint in commit order. A writer that stays open holds up the checkpoint, and every new writer behind it, which is why the wait for the locks has a limit.

Debezium captures the checkpoint row like any other change. The run applies source transactions up to and including it and compares silver with the numbers it read in that transaction. There is no watermark and no grace period. The checkpoint’s commit time, which the run record keeps, is the time on its END marker.

A run that dies after writing its checkpoint leaves a row that the next run passes over as one more complete source transaction.

### Incident reports, schema changes and time travel

A run that is blocked by a failed check writes an incident report, before its run record. A run that is blocked for another reason, such as a lost lock, only records the reason. The report is a Markdown file and a JSON file under `reports/incidents/`. It names the failed checks, the offending keys and source transactions, the branch and snapshot ids to inspect, and the DuckDB query that reproduces each failure. For C5, which runs in Postgres, the query is one for Postgres. The branches are dropped when the next run starts; the snapshots stay readable by id.

An Iceberg schema belongs to the table, not to a branch, so a new column is visible on `main` at once. Schema changes to silver are therefore additive and nullable, and are made by a separate `ledgerlake migrate` step, which changes the table’s schema without changing any published row. `init` and `migrate` are the only two writes to a silver table’s `main` outside publish, and neither changes a published row.

`ledgerlake migrate`:

- It adds the columns that the contract declares as added later and that silver does not have. The declaration is code: the source type, the silver type and the row contract of the column, reviewed like any other change. `migrate` never takes a type from the source. Milestone 5b declares one column, `journal_lines.memo`, as text.
- `init` creates the silver tables without such columns; only `migrate` adds them. A new lake is therefore one `migrate` behind the contract, which lets scenario 7 be played on a clean clone.
- It makes one commit per table, which changes the schema and adds no snapshot. Run again, it does nothing.
- It holds the run’s advisory lock, and refuses while a run is active or a publish is unfinished.
- It does not ask whether the source has the column. Migrating silver first and the source second is the order that loses nothing.
- In the other order, a line published between the two has NULL in silver although the source has a value. No later run repairs that, because a published row is never changed. The run that leaves the column out says so; no check fails. Bronze has the value.

A new nullable column that nobody has declared still passes C5 and stays out of silver.

Silver supports time travel by snapshot: `SELECT ... FROM silver.journal_lines AT (VERSION => <snapshot id>)`, with an id from the run record. Rollback is not offered: rolling a table back would leave the cursor pointing past the removed rows, and it would be a write to `main` outside publish.

## Invariants and contracts

The gate runs fifteen checks in three groups: row contracts (C), ledger invariants (I) and source consistency (S). Each check is one named SQL file or Pydantic model with its own unit test.

| ID | Check | On failure |
| --- | --- | --- |
| C1 | Row image parses against the table’s contract: required fields, types, enums | Quarantine the source transaction |
| C2 | `amount_minor` is a positive integer; `side` is `DEBIT` or `CREDIT`; `currency` is EUR, USD or JPY | Quarantine the source transaction |
| C3 | Every line references an entry and an account, and every reversal an entry, that exist in published silver or earlier in this run | Quarantine the source transaction |
| C4 | No delete or truncate on a captured table; no update on a journal table; an account update has a `before` image and changes only its three counters | Block the run, severity critical |
| C5 | The source schema matches the contract. A new nullable column passes, and so does a column declared as added later that is not there yet | Block the run |
| I1 | Each entry’s debits equal its credits, and every line is on an account in the entry’s currency | Block the run |
| I2 | Every entry has at least two lines | Block the run |
| I3 | `business_key` is unique across silver | Block the run |
| I4 | An entry is reversed at most once | Block the run |
| I5 | No merchant account has an available balance below zero, computed from its lines | Block the run |
| I6 | Trial balance: across the ledger, debits equal credits per currency | Block the run |
| I7 | In each source transaction, the change of each account’s `balance_minor` equals the signed sum of that transaction’s lines on the account | Block the run |
| I8 | Primary keys are unique in every silver table | Block the run |
| S1 | Line count and debit and credit totals per currency match the checkpoint | Block the run |
| S2 | Each account’s balance computed in the lake, and its cached `balance_minor` in silver, equal `balance_minor` in Postgres at the checkpoint | Block the run |

Notes on single checks:

- **C1** and **C2** look at the same rows: C2 is the value of `amount_minor`, `side` and `currency`, C1 is everything else, a missing column included.
- **C3** is judged in commit order. A reversal of a quarantined entry is therefore quarantined too, instead of blocking the run (F32). Inside one source transaction the order of the rows does not matter. An entry of type `REVERSAL` that names no entry fails, and so does an entry that reverses itself.
- **C4** fails an account update without a `before` image, so a lost `REPLICA IDENTITY FULL` is noticed. It names every operation that is not an insert or an account update, on all four captured tables.
- **I7** compares `after` minus `before` with the lines, per source transaction. An account with lines and no update counts as a change of zero. Because it never looks at history, it names the source transaction to resolve and needs no exception for degraded accounts (F22).
- **I8** exists because a balanced entry applied twice is still balanced: without it, a duplicate would pass I1, I2 and I6 (F5).
- **S2** tests both that the lines arrived and that the account images arrived.

### Watching the lake

Freshness and row counts are not checks of the gate, so the gate keeps its fifteen. They are in `ledgerlake status`, which reads the run records and Postgres, takes no lock and writes nothing (milestone 5b).

| Question | Measured as | Threshold | If it is exceeded |
| --- | --- | --- | --- |
| Is the published data fresh? | The time in Postgres now, less the commit time of the checkpoint of the latest `complete` run | 60 minutes; `--max-age MINUTES` changes it | `status` says so and exits with 1. The same if no run has completed |
| Did the latest `complete` run bring an unusual number of lines? | The lines of a run are the `line_count` of its checkpoint less that of the `complete` run before it, and less zero for the first. They are compared with the median of the ten `complete` runs before it that brought more than zero; of an even number, the lower of the two in the middle. `status` says nothing with fewer than three of those, or if the run brought zero or fewer: a delete in the source lowers the count | More than ten times the median, or less than a tenth | `status` prints a warning. The exit code does not change |

- Whatever the age, `status` names every run that was blocked since the latest `complete` one, with its reason. A blocked run does not change the exit code: that says one thing, the age.
- A run that ended without a record, for example because its checkpoint did not arrive, cannot be named. If the data is old and no run is recorded since, `status` says that a run may have failed before it wrote a record.
- If Postgres or the catalog cannot be reached, `status` says which, and exits with 2.

Why neither may block a run:

- **Freshness.** A run compares with a checkpoint that it has just written, so inside the gate the data is always fresh. What goes stale is a lake where no run completes, and there no gate runs. A gate that blocked on old data would also keep it old.
- **Row count.** S1 compares the line count with the source exactly. What a count against earlier runs adds is a hint about the source: a day with ten times the traffic. That can be right, so it is for a person to judge. Runs start when a person starts them, so the number also follows the time between two runs, and at the size of the demo the warning is often there.

Both times come from the clock of Postgres. The clock of a container and that of its host can differ, for example after a laptop has slept.

## Failure scenarios the demo must show

The demo is nine scripted failures, each with an automated test that asserts the expected result. The first five ship in the MVP.

| # | Scenario | Injected by | Expected result | In |
| --- | --- | --- | --- | --- |
| 1 | Events delivered twice | A script produces again messages already in a topic, once before the run that applies them and once after it | Bronze holds every copy; silver holds one row | MVP |
| 2 | Writer killed after its commit | Bronze writer stopped at the crash point after the Iceberg commit, then restarted | No duplicate (topic, partition, offset) in bronze; no duplicate rows in silver | MVP |
| 3 | Unbalanced entry in the source | The unbalanced-entry fault | Run blocked: I1 and I6 fail, I7 and S2 pass; `main` unchanged; incident report written. After `resolve`, the next run publishes | MVP |
| 4 | Malformed row | The missing-account fault | That source transaction quarantined on C3; the rest of the run published | MVP |
| 5 | Query the past | Time-travel query on `silver.journal_lines` at the snapshot of an earlier run | Balances as they were at that run | MVP |
| 6 | Out-of-order arrival | Entries flow while a writer without the lines topic takes the place of the bronze writer. When the other four topics are in bronze, a run starts with `--checkpoint-timeout 15`. Then the usual writer starts again | The run exits non-zero after its timeout, names the first incomplete source transaction and leaves no run record; `main` unchanged. Once the lines have arrived, the next run publishes everything, and no (topic, partition, offset) is in bronze twice or missing | 5a |
| 7 | Additive schema change | The new-column fault, before and after `migrate` | The run before `migrate` publishes, without the column. After `migrate`, the next run publishes the memos it brings; lines published before have NULL | 5b |
| 8 | Breaking schema change | The changed-type fault | Run blocked on C5 before it reads bronze; `main` unchanged; the report says that `resolve` cannot clear it. Once the type is put back, the next run publishes; the entry that the fault wrote is in quarantine on C2, and S1 passes | 5a |
| 9 | Illegal delete in the source | The delete fault | Run blocked on C4; `main` unchanged. After `resolve`, the next run publishes; silver still has the line, and the account of the line is degraded | 5a |

`uv run ledgerlake dev demo` starts the stack, seeds traffic, then plays the scenarios in order and prints what happened after each. It plays 1 to 5 in the MVP and all nine from milestone 5b. It must finish in a few minutes on a laptop: 1 to 5 take about two minutes, and 6 to 9 are expected to add about two more. The times are measured for the check-in of 5b; if all nine take more than five minutes, the owner decides what to leave out.

- Its steps are the commands of this spec, printed as a person would type them, with their real output. The steps that have no command are named in words: waiting until everything has arrived in bronze, stopping the writer at its crash point or keeping it from one topic, and starting it again.
- After each scenario it compares the state of Postgres and the lake with the expected result above. At the first difference it stops and exits non-zero, so it cannot tell a success that did not happen. It counts the quarantined set in both directions: a quarantined insert is in Postgres and not in silver, a quarantined delete is in silver and not in Postgres.
- The writer of scenario 6 is the ordinary `BronzeWriter`, given four topics in place of five by the code of the demo and of the test. It runs beside the run, because the checkpoint has to arrive too. It may start only after a full writer has committed: each commit carries the stored offset of the lines topic on, but a first commit without that topic would store none, and the full writer would then refuse to start.
- It leaves the stack running, so that its results can be looked at. `dev down` removes it.
- What it checks in scenario 5 are the balances that the two commands have printed.
- It can be played again on the same stack, but not for ever: scenario 1 sends everything in Kafka again, twice, so the topics grow four-fold each time. What `migrate` does in scenario 7 can be seen only once on a stack. When it is played again, the demo says that silver has the column already, and checks the rest. If a source transaction is already blocked when it starts, its first run is blocked too, and it says so and stops.

## Repo layout and conventions

One repo, one `uv` project, with the source, the lake code and the infrastructure config side by side.

```text
ledgerlake/
  README.md             architecture diagram, demo GIF, quickstart, known limits
  LICENSE               MIT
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
  infra/                Debezium config, the bronze writer's image, DuckDB extension checksums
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
| Property | Random seeder traffic keeps the ledger rules true in Postgres; any reordering across topics and any repetition of a recorded event stream gives the same silver rows | Hypothesis |
| Source integration | The schema and the seeder against a real Postgres: the database rejects each bypass, and concurrent connections never deadlock or overdraw | testcontainers |
| End to end | A change in Postgres appears in published silver | Docker Compose |
| Scenario | One test per failure scenario in the demo | Docker Compose |

Crash tests stop the process at a named crash point in the code, switched on by an environment variable, so they are deterministic and need no timing. No test uses a sleep or a retry loop to get past a race.

The journal tables cannot be emptied, so every test that writes to the source gets a fresh database.

GitHub Actions runs three jobs on every push to any branch and on every pull request: lint and types, then unit, property and source integration tests, then end-to-end and scenario tests. The README shows a badge for each job.

## Milestones and acceptance criteria

The MVP is milestones 0 to 4, built in order, with milestone 3 in two parts. Each ends with its own check-in. Work inside a milestone can run in parallel where the table below allows it; the next milestone starts only when the verifier signs off. Milestone 5 comes after the MVP, in two parts, 5a and then 5b, under the same rules.

- **Milestone 0, spike.** Done on 2026-12-27; see `docs/checkins/M0.md`. Its criteria were:
  - a row inserted in Postgres is readable from an Iceberg table in DuckDB;
  - PyIceberg has written to a branch and the publish step has moved `main` to it against Lakekeeper;
  - a deliberate publish conflict was provoked and rejected;
  - Debezium was killed in the middle of a source transaction and its event counts were checked afterwards;
  - every image version is pinned;
  - ADR-0001 answers each of the ten open questions of spec 0.3 with a command and its real output.
- **Milestone 1, source schema and seeder.** Done when:
  - the roles and the schema apply to a fresh Postgres;
  - direct-SQL tests show the database rejects an unbalanced entry, an entry with one line, and an update, a delete or a truncate of a journal table;
  - a direct-SQL test shows the database accepts a balanced entry without its counter updates;
  - the seeder writes all four entry types from several connections without a deadlock or a negative available balance;
  - a property test shows that random seeder traffic leaves every entry balanced, no merchant account below zero and every cached balance equal to its lines;
  - the three MVP faults in Postgres exist;
  - CI runs lint and tests on every push.
- **Milestone 2, walking skeleton.** Done when:
  - `dev up` performs the whole setup sequence and can be run a second time;
  - entries, lines and accounts flow from `dev seed` to all three published silver tables;
  - the run has the branch, audit and publish steps, with two checks, I1 and I8, and no checkpoint yet;
  - a property test shows that any reordering across topics and any repetition of a recorded event stream gives the same silver rows;
  - an end-to-end test proves the flow in CI;
  - scenario 2 passes;
  - two writers started on the same offsets leave no duplicate (topic, partition, offset);
  - the writer exits when a stored offset no longer exists;
  - a test shows that `dev up` refuses to start Debezium when the configured slot does not exist;
  - `ledgerlake init` verifies the DuckDB extension checksums and stops on a mismatch;
  - Debezium Server runs with a heap limit, and the stack’s memory is measured again;
  - CI starts the stack on Linux, which the spike did not do;
  - `spike/` is deleted in its own commit once the end-to-end test passes.
- **Milestone 3a, checkpoint and recovery.** Done when:
  - a run writes a checkpoint, with C5 inside it, and S1 and S2 pass against it;
  - run records have `seq` and the three states;
  - tests kill the run after each publish commit and before the `complete` record, and the next run ends with no duplicate and no missing row;
  - two runs started at once: the second refuses;
  - a run whose lock was lost does not publish, and the next run succeeds.
- **Milestone 3b, audit gate.** Done when:
  - all fifteen checks have tests;
  - quarantine, `resolve` and the incident report work, and the report says which failures `resolve` can clear;
  - the run after a quarantine publishes, with S1 and S2 accounting for the quarantined set;
  - scenarios 1, 3 and 4 pass.
- **Milestone 4, demo and README.** Done when:
  - `uv run ledgerlake dev demo` plays scenarios 1 to 5 on a clean clone;
  - `resolve` writes nothing without `--yes`;
  - scenario 5 passes;
  - the README has the diagram, a demo GIF, a quickstart that works in PowerShell and the known limits listed below;
  - every component has its ADRs and study note.
- **Milestone 5a, the other failures of the source and of capture, after the MVP.** Done when:
  - on a bronze that a test has written for itself, with two source transactions of the same id, one at or below the cursor and one above it, a run applies the second one whole and nothing of the first, and `resolve` and the queries of the incident report show the changes of the second one only;
  - with both of them above the cursor, the run stops with an error that names the id: it applies nothing, and after run step 1, which every run does first, it adds no snapshot to any lake table, no run record and no branch;
  - `dev fault` has `delete-line`, `change-type` and `restore-type`;
  - scenario 6 passes;
  - scenario 8 passes;
  - scenario 9 passes, also when an earlier run had published the line that is deleted;
  - what is new has its ADR, and the study notes that it touches are up to date.
- **Milestone 5b, schema evolution and watching the lake.** Done when:
  - `migrate` adds the declared column, and `main` of each silver table still is the same snapshot with the same rows;
  - `migrate` run a second time commits nothing, and it refuses while a run is active or a publish is unfinished;
  - a source without the declared column passes C5, and one where it has another type or is NOT NULL fails;
  - `init` creates silver without the declared column, and a run that leaves the column out although the source has it says so;
  - scenario 7 passes;
  - `status` exits with 1 when the checkpoint of the latest `complete` run is older than the limit or no run has completed, and with 0 otherwise, whether or not blocked runs follow it; in both cases it names those;
  - `status` exits with 2 when Postgres or the catalog cannot be reached;
  - `status` writes nothing and waits for no lock: it answers while a run is active, and no lake table has a new snapshot and Postgres no new row afterwards;
  - `status` warns about a run with an unusual number of lines, and not about one within the limits, one that brought zero lines or fewer, or one with too few runs before it;
  - `uv run ledgerlake dev demo` plays all nine scenarios, and can be played a second time on the same stack;
  - the README describes the nine scenarios and states the two known limits that are new;
  - `docs/demo/demo.txt` is recorded again with all nine scenarios, and the GIF is drawn from it;
  - what is new has its ADR, and the study notes that it touches are up to date.

What may run in parallel inside a milestone:

| Milestone | Can run in parallel | Must be in order |
| --- | --- | --- |
| 0, spike | Nothing. One person should be able to follow it | Compose, then CDC, then bronze, then branch and publish |
| 1, source | CI and lint setup; the seeder, once the schema is merged | Schema first |
| 2, skeleton | Bronze writer; applier assembly against recorded events | The envelope and run-record schemas first; the end-to-end test last |
| 3a, checkpoint | Checkpoint with S1 and S2; run records with recovery | The run-record schema first; the crash and lock tests last |
| 3b, gate | Contracts C1 to C4; invariants I2 to I7; incident report | Quarantine before `resolve`; the scenarios last |
| 4, demo | README and study notes; demo command | GIF last |
| 5a, failures | Scenario 6; the changed type with scenario 8; the delete fault with scenario 9 | The transaction-id rule first, because it changes what every run reads |
| 5b, evolution | `migrate` with scenario 7; `status` | The declared column in the contract before `migrate`; the demo, the README and the GIF last |

Known limits the README states:

- Publishing three tables is three commits. A reader that needs one consistent view reads the snapshot ids from the latest `complete` run record.
- Capture starts with an empty database. An existing database would need an initial snapshot, which is not supported.
- A degraded account stays degraded. A quarantined real transaction usually touches a platform account such as `BANK_CASH`, and S2 then no longer checks that account.
- Rollback of a silver table is not offered, only time travel.
- A publish rejected after the first table needs a person. It cannot happen while the run’s lock holds.
- From milestone 5b: a line published after the source got a new column and before `migrate` has NULL in that column of silver for good.
- From milestone 5b: nothing expires snapshots or compacts small files, so the lake grows with every commit until `dev down`.

## Spike results

Spec 0.3 listed ten open questions here. The spike settled all of them by running the pinned components, and no fallback was needed. ADR-0001 has each answer with its command and output.

| # | Question | Answer |
| --- | --- | --- |
| 1 | Does PyIceberg `upsert` accept a `branch` argument? | Yes |
| 2 | Do snapshot properties survive through Lakekeeper? | Yes |
| 3 | Does Debezium Server deliver the transaction topic through its Kafka sink? | Yes |
| 4 | Are the END marker’s event counts usable, also after Debezium is killed mid-transaction? | Yes. Events can repeat after a restart, so the count is of distinct events |
| 5 | Does the publish step reject a conflict? | Yes, by the ancestor check and by the catalog |
| 6 | Does an empty append create a first snapshot through Lakekeeper? | Yes |
| 7 | Can DuckDB read a snapshot that exists only on a branch? | Yes, by snapshot id |
| 8 | Does a slot created before the first write capture every row, and do `CHECK` and `UNIQUE` hold in a `replica` session? | Yes to both |
| 9 | How is DuckDB’s Iceberg extension pinned? | By checksum of the extension files |
| 10 | How much memory and start time? | About 1.6 GiB when busy; 20 to 70 seconds on the owner’s machine |

What the spike did not cover is listed in ADR-0001, section 4. The main item is that nothing has run on Linux yet.

Two findings changed this spec beyond the answers:

- Debezium creates a missing slot by itself, without an error. `dev up` step 7 guards against it. A slot that is lost while the pipeline runs is not guarded there. S1 blocks the run, because the lines written in the gap are in the checkpoint’s count and not in silver. Milestone 2 tried Debezium’s offset mismatch strategy, which its log names. Debezium stops by itself when the slot was dropped and made again. When the slot was only moved past the stored offset, it streams on under the default and under `trust_offset`, and logs a warning. The setting is therefore left alone (ADR-0005).
- A transaction can have more than one BEGIN marker after Debezium loses its offsets. Nothing counts BEGIN markers: completeness uses the END marker only.

## Out of scope for the MVP

These are left out on purpose, and the README lists them as possible extensions:

- A ledger service: an API, request idempotency, a transactional outbox and authentication. `payment-ledger-recon` covers that side.
- A compose profile that captures from the database of `payment-ledger-recon`, so that the two repositories form one system. It needs an initial snapshot of existing data.
- Rebuilding silver from bronze, which is what would clear a degraded account.
- Snapshot expiry and compaction. They were planned for milestone 5 and are left out, because each part costs a promise and gains nothing at this size:
  - Compacting bronze rewrites the only raw copy in the lake, and it leaves a latest snapshot without offsets, which stops the bronze writer for good.
  - Compacting silver would have to go through a branch, the audit and a publish like any run. One run adds one small file per table.
  - Expiring silver’s snapshots breaks time travel to earlier runs, the snapshot ids in the run records and the queries in the incident reports.
  - PyIceberg 0.12.0, which makes every write here, has no compaction, and its expiry removes snapshots from the metadata without deleting a file, so it frees no space. The documentation of Lakekeeper describes jobs in the catalog that do both. They would be a second writer to the tables, outside every rule of this spec.
- Publishing three tables in one catalog commit. Lakekeeper has an endpoint for it, but PyIceberg has no client for it.
- An orchestrator such as Dagster or Airflow. The CLI is enough.
- dbt models and a gold layer. The README shows example queries instead.
- A stream processor, Grafana dashboards and Prometheus metrics.
- An MCP server that lets an agent read audit runs and incident reports.
- Multiple tenants, currency conversion and holds on balances.
- Kubernetes, cloud deployment and load benchmarks.
