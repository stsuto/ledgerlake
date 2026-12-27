# Ledger-to-lakehouse: project spec

Spec version 0.1 · 2026-12-27 · working copy; this file is the source of truth for the repo

## Summary and goals

Ledgerlake (working name) is a small payments ledger whose every change is captured into an Iceberg lakehouse. No batch reaches the published tables until it passes contract, ledger-math and reconciliation checks. The whole system runs on one machine with `make demo` and no cloud account.

The repo has to work for three readers:

- **Recruiter, 30 seconds.** The top of the README shows the architecture diagram, a demo GIF and green CI badges.
- **Backend interviewer in payments.** A double-entry ledger with idempotent writes, a transactional outbox, concurrency-safe balances and property-based tests.
- **Data platform interviewer.** CDC with exactly-once landing, write-audit-publish on Iceberg branches, quarantine, time travel and schema evolution.

Decisions already made:

- Python for every component we write.
- Open-source components only, with no license keys.
- No Spark or Flink. Debezium is the only JVM process.
- Iceberg’s own table branches for write-audit-publish, not Nessie or lakeFS.

Non-goals: this is not a payment processor. It holds no card data, moves no real money and implements no card or bank protocols. It is also not a performance benchmark and not a multi-node deployment.

## Architecture

Data moves through three stages in one compose file, and only the last stage can change what readers see.

```mermaid
flowchart TD
  subgraph S1["Source system"]
    LG["Load generator<br/>payments and faults"] --> LS["Ledger service<br/>FastAPI, idempotent"] --> PG[("Postgres<br/>ledger and outbox")]
  end
  subgraph S2["Change capture"]
    DBZ["Debezium<br/>reads the WAL"] --> RP["Redpanda<br/>one topic per table"] --> BW["Bronze writer<br/>exactly-once commits"] --> BR[("Bronze change log<br/>Iceberg, append-only")]
  end
  subgraph S3["Write, audit, publish"]
    AP["Applier<br/>upserts to a branch"] --> AB["Audit branch<br/>isolated snapshot"] --> AG{"Audit gate<br/>checks every batch"}
    AG -- pass --> PUB[("Published tables<br/>main, fast-forwarded")]
    AG -- fail --> Q["Quarantine<br/>plus incident report"]
  end
  PG --> DBZ
  BR --> AP
```

Everything runs on MinIO object storage, a Lakekeeper catalog and DuckDB for checks.

A failed audit sends the batch to quarantine and leaves the published tables untouched. Bronze keeps every raw event either way.

| Component | Choice | Why this one |
| --- | --- | --- |
| Ledger service | FastAPI, SQLAlchemy 2, Alembic, Pydantic 2 | Standard Python backend stack; typed end to end |
| Source database | Postgres with `wal_level=logical` | Transactions, constraints and logical replication in one place |
| Change capture | Debezium Postgres connector | Open source. Redpanda Connect’s [`postgres_cdc` input](https://docs.redpanda.com/redpanda-connect/components/inputs/pg_stream) and [`iceberg` output](https://docs.redpanda.com/redpanda-connect/components/outputs/iceberg) need an enterprise license |
| Event log | Redpanda, single node | Kafka API in one container |
| Object storage | MinIO | S3 API on the laptop |
| Iceberg catalog | [Lakekeeper](https://github.com/lakekeeper/lakekeeper) | Apache-licensed REST catalog with a minimal Postgres and MinIO compose example |
| Table writes | [PyIceberg](https://py.iceberg.apache.org/api/) | Documents appending to a branch, creating branches and fast-forwarding `main` |
| Checks and queries | DuckDB | SQL over Arrow scans for the audit; reads published tables through the catalog |
| Tooling | uv, ruff, mypy strict, pytest, Hypothesis, testcontainers | Fast feedback for agents and reviewers |
| CI | GitHub Actions | Free for public repos; badges on the README |

PyIceberg owns every write to Iceberg. DuckDB’s [`MERGE INTO` on Iceberg](https://duckdb.org/docs/2.0/core_extensions/iceberg/writing_to_iceberg.html) is the fallback for upserts; it is merge-on-read only and its docs show no branch syntax.

The code splits into five Python packages in one repo: `ledger` (the service), `loadgen`, `lake.bronze`, `lake.applier` and `lake.audit`. A single CLI, `ledgerlake`, runs each lake step on demand.

## Ledger domain model

The ledger is double-entry and append-only: money moves only by inserting a transaction whose postings sum to zero.

| Table | Key columns | Rules |
| --- | --- | --- |
| `accounts` | `id`, `owner_ref`, `type`, `currency`, `overdraft_limit_minor` | One currency per account. `type` and `currency` never change |
| `transactions` | `id`, `kind`, `status`, `reverses_id`, `client_id`, `idempotency_key`, `request_hash`, `posted_at` | `(client_id, idempotency_key)` is unique. Status moves from `pending` to `posted` or `failed`, never back |
| `postings` | `id`, `transaction_id`, `account_id`, `amount_minor`, `currency` | Never updated or deleted. At least two per transaction. Sum per transaction and currency is zero |
| `balances` | `account_id`, `balance_minor`, `version` | Written in the same database transaction as the postings. Always equals the sum of the account’s postings |
| `outbox_events` | `id`, `aggregate_id`, `event_type`, `payload` | Inserted in the same database transaction as the state change. Never updated |

Money rules:

- Amounts are signed integers in minor units (cents). No floats anywhere in the codebase.
- A positive posting raises the account’s balance and a negative one lowers it. Debit and credit labels are derived for display. This is a deliberate simplification of accounting sign conventions.
- The MVP supports EUR and USD with no currency conversion. A transfer between accounts in different currencies is rejected.
- Account types are `customer`, `merchant`, `fee` and `external`. Only `external` accounts may go negative without a limit; they represent money entering or leaving the system.

How a transfer is written, in one database transaction:

1. Look up the idempotency key. Same key and same request hash returns the stored response. Same key with a different hash is a conflict.
2. Lock the `balances` rows of every account involved with `SELECT ... FOR UPDATE`, in ascending account id order to prevent deadlocks.
3. Check the overdraft limit of each account being lowered.
4. Insert the transaction and its postings, update the balances, insert the outbox event.
5. Commit. A deferred constraint trigger rejects the commit if the postings do not sum to zero.

The database enforces what it can: `CHECK (amount_minor <> 0)`, the zero-sum trigger, and a service role with no `UPDATE` or `DELETE` rights on `postings`. A reversal is a new transaction with mirrored postings, linked by `reverses_id`. A transaction can be reversed once.

## Ledger service API

The API is six JSON endpoints, and every write requires an `Idempotency-Key` header.

| Method and path | Does | Notes |
| --- | --- | --- |
| `POST /accounts` | Creates an account | Body: `owner_ref`, `type`, `currency`, optional `overdraft_limit_minor` |
| `GET /accounts/{id}` | Returns the account with its current balance | Balance read from `balances` |
| `GET /accounts/{id}/postings` | Returns the account statement | Cursor pagination, newest first |
| `POST /transfers` | Moves money between two accounts | Body: `source_account_id`, `destination_account_id`, `amount_minor`, `currency`, optional `reference` |
| `POST /transactions/{id}/reversal` | Reverses a posted transaction | Fails if already reversed |
| `GET /transactions/{id}` | Returns a transaction with its postings |  |

Write semantics:

- A replayed request with the same key and body returns the original response, status code included.
- The same key with a different body returns `409 Conflict`.
- Insufficient funds, currency mismatch and unknown accounts return `422` with a machine-readable error code.
- Errors use the `application/problem+json` format.
- The caller is identified by an `X-Client-Id` header, which scopes idempotency keys. Real authentication is out of scope and the README says so.

The service also exposes `GET /healthz` and `GET /readyz`, and writes structured JSON logs with a request id on every line.

## CDC and bronze layer

Bronze is an append-only Iceberg table of raw change events, written exactly once and never blocked by the audit gate.

Change capture:

- Debezium captures `accounts`, `transactions`, `postings` and `outbox_events`. It takes an initial snapshot, then streams from the write-ahead log.
- Each table gets its own Redpanda topic. `balances` is not captured; the lake derives balances from postings.
- Debezium’s transaction metadata is switched on, so the stream carries begin and end markers with event counts for each source transaction.

Bronze table `bronze.cdc_events` has one fixed envelope schema for every source table:

| Column | Holds |
| --- | --- |
| `source_table`, `op` | Which table changed and how: create, update, delete or snapshot read |
| `lsn`, `source_tx_id`, `source_ts` | Position and time of the change in Postgres |
| `topic`, `partition`, `offset` | Position of the event in Redpanda |
| `key`, `before`, `after` | Row key and row images as JSON strings |
| `batch_id`, `ingested_at` | Which bronze commit wrote the row, and when |

Keeping row images as JSON makes bronze immune to source schema changes. Typed columns appear only in silver.

The bronze writer is a Python Kafka consumer that commits in micro-batches. Each Iceberg commit stores the consumed offsets per topic partition in its snapshot properties. On start, the writer seeks to the offsets in the latest bronze snapshot and ignores the consumer group’s position. Data and offsets therefore commit atomically, and a crash between them cannot duplicate or drop events.

## Applier and audit gate

Silver tables change only when a run writes to an isolated branch, passes every check, and fast-forwards `main`. A failed run leaves `main` exactly as it was.

One run of `ledgerlake run`:

1. **Read.** Load bronze events after the offsets recorded by the last published run.
2. **Assemble.** Group events by source transaction, using Debezium’s end markers and event counts. Only complete source transactions are applied, so the lake never shows half a transfer. Incomplete ones wait for the next run.
3. **Deduplicate.** Drop repeated events by source table, primary key and LSN.
4. **Validate rows.** Parse each row image against its Pydantic contract. If any row of a ledger transaction fails, the whole ledger transaction goes to `quarantine.rejected_events` with a reason.
5. **Write.** Create a branch `audit_<run_id>` on each silver table from the head of `main`. Append postings; upsert accounts and transactions.
6. **Audit.** Run every invariant and reconciliation check against the branch snapshots with DuckDB.
7. **Publish or block.** On a pass, fast-forward `main` to the branch on each table and drop the branch. On a fail, keep the branch for inspection, write an incident report, and exit non-zero.

Silver tables are `silver.accounts`, `silver.transactions` and `silver.postings`. Every run appends one row to `ops.audit_runs` with its offsets, snapshot ids, check results and outcome.

Iceberg branches are per table, so publishing three tables is three commits, not one. The run publishes in a fixed order and marks the run record complete last. A reader that needs a consistent view across tables reads the snapshot ids from the latest complete run record. The README states this limit openly.

The incident report is a Markdown file and a JSON file under `reports/incidents/`. It names the failed checks, the offending keys, the branch to inspect and the DuckDB query that reproduces each failure.

## Invariants and contracts

The gate runs fifteen checks in three groups: row contracts (C), ledger invariants (I) and reconciliation against the source (R). Each check is one named SQL file or Pydantic model with its own unit test.

| ID | Check | On failure |
| --- | --- | --- |
| C1 | Row image parses against the table’s contract: required fields, types, enums | Quarantine the ledger transaction |
| C2 | `amount_minor` is a non-zero integer; `currency` is EUR or USD | Quarantine the ledger transaction |
| C3 | Every posting references an account and a transaction that exist in the run or in published silver | Quarantine the ledger transaction |
| C4 | No delete on `postings` or `transactions`; no update that changes a posting | Block the run, severity critical |
| C5 | A change to a source column not in the contract is additive and nullable | Block the run |
| I1 | Postings sum to zero per transaction and currency | Block the run |
| I2 | Every transaction has at least two postings | Block the run |
| I3 | `(client_id, idempotency_key)` is unique across silver | Block the run |
| I4 | Status transitions are legal; a transaction is reversed at most once | Block the run |
| I5 | No account is below its overdraft limit after the run | Block the run |
| I6 | Sum of all postings across the ledger is zero per currency | Block the run |
| R1 | Posting count and amount totals match Postgres for everything older than the watermark minus a grace period | Block the run |
| R2 | Per-account balance derived in the lake equals `balances` in Postgres at the watermark | Block the run |
| R3 | Lag between the newest source commit and the newest published snapshot is under the freshness target | Warn |
| R4 | Run row count is within the normal range of recent runs (median absolute deviation) | Warn |

Reconciliation compares a moving source with a lagging copy, so R1 and R2 compare only data older than a watermark. The watermark is the source timestamp of the last complete transaction in the run. The grace period and the freshness target are configuration values, set during milestone 3.

## Failure scenarios the demo must show

The demo is nine scripted failures, each with an automated test that asserts the expected result. The first five ship in the MVP.

| # | Scenario | Injected by | Expected result | In |
| --- | --- | --- | --- | --- |
| 1 | Client retries a transfer | `loadgen` resends a request with the same idempotency key | One transaction; identical response | MVP |
| 2 | Events delivered twice | Bronze writer killed after the Iceberg commit, then restarted | No duplicate rows in bronze or silver | MVP |
| 3 | Unbalanced transaction reaches bronze | Script appends a forged event that bypasses the service | Run blocked on I1; `main` unchanged; incident report written | MVP |
| 4 | Malformed event | Forged posting with currency `XXX` | That transaction quarantined; the rest of the run published | MVP |
| 5 | Query the past | Time-travel query on `silver.postings` at the snapshot before scenario 3 | Balances as they were; rollback command documented | MVP |
| 6 | Out-of-order arrival | Postings topic paused while transactions flow | Incomplete transactions wait; nothing partial is published | Later |
| 7 | Additive schema change | Alembic migration adds nullable `postings.memo` | Pipeline keeps running; column appears in silver | Later |
| 8 | Breaking schema change | Migration changes the type of `amount_minor` | Run blocked on C5 | Later |
| 9 | Illegal delete in the source | Superuser runs `DELETE` on a posting | Run blocked on C4; delete not applied to silver | Later |

`make demo` starts the stack, runs traffic, then plays scenarios 1 to 5 in order and prints what happened after each. It must finish in a few minutes on a laptop.

## Repo layout and conventions

One repo, one `uv` workspace, with the service, the lake code and the infrastructure config side by side.

```text
ledgerlake/
  README.md             architecture diagram, demo GIF, quickstart, known limits
  SPEC.md               this document
  CLAUDE.md             conventions for agents
  Makefile              up, down, demo, test, lint
  compose.yaml
  pyproject.toml
  docs/adr/             one decision record per choice
  docs/learning/        one study note per component
  services/ledger/      FastAPI app, models, migrations, tests
  services/loadgen/     traffic and fault injection
  lake/bronze/          Kafka consumer and Iceberg writer
  lake/applier/         assembly, contracts, branch writes
  lake/audit/           checks as SQL files, gate, incident report
  lake/cli.py           the ledgerlake command
  infra/                Debezium, Redpanda, Lakekeeper and MinIO config
  tests/integration/    compose-backed end-to-end tests
  tests/scenarios/      one test per failure scenario
  .github/workflows/    ci.yaml
```

Conventions for every agent and every commit:

- This spec is the source of truth. A change in behavior starts with a change to `SPEC.md`.
- A decision that fills a gap in the spec gets a short record in `docs/adr/`.
- No task is done until `make lint test` passes.
- Type hints everywhere, mypy in strict mode.
- No floats in any money path. A test scans the money modules for `float`.
- Every container image is pinned by version tag, never `latest`.
- Small commits, one concern each, conventional commit messages.
- A separate verifier agent checks each milestone against its acceptance criteria and writes no feature code.
- Each component gets a study note in `docs/learning/`: what it does, why it is built this way, and the questions an interviewer is likely to ask.

## Testing and CI

Tests run at five layers, and the two slowest layers run the real compose stack.

| Layer | Covers | Tools |
| --- | --- | --- |
| Unit | Money math, row contracts, each check’s SQL against small fixtures | pytest, in-memory DuckDB |
| Property | Random sequences of transfers and reversals keep I1, I5 and I6 true; concurrent transfers never deadlock or overdraw | Hypothesis |
| Service integration | The API against a real Postgres: idempotency, locking, database constraints | testcontainers |
| End to end | A change in Postgres appears in published silver | Docker Compose |
| Scenario | One test per failure scenario in the demo | Docker Compose |

GitHub Actions runs three jobs on every pull request and on `main`: lint and types, unit and property and service tests, then end-to-end and scenario tests. The README shows a badge for each job and a coverage badge.

## Milestones and acceptance criteria

The MVP is milestones 0 to 4, built in order. Work inside a milestone can run in parallel; the next milestone starts only when the verifier signs off.

- **Milestone 0, spike.** Done when a row inserted in Postgres is readable from an Iceberg table in DuckDB, PyIceberg has written to a branch and fast-forwarded `main` against Lakekeeper, every image version is pinned, and ADR-001 answers each open question below.
- **Milestone 1, ledger service.** Done when the six endpoints pass service integration tests, the property tests are green, and CI runs lint and tests on every push.
- **Milestone 2, walking skeleton.** Done when postings flow from the API to published `silver.postings` under `make up`, an end-to-end test proves it in CI, and scenario 2 passes.
- **Milestone 3, audit gate.** Done when all fifteen checks have tests, quarantine and the incident report work, and scenarios 3 and 4 pass.
- **Milestone 4, demo and README.** Done when `make demo` plays scenarios 1 to 5 on a clean clone, the README has the diagram, a demo GIF, a quickstart and the known limits, and every component has its ADRs and study note.
- **Milestone 5, hardening, after the MVP.** Scenarios 6 to 9, a check that every outbox event matches a posted transaction, and snapshot expiry with compaction.

## Open questions for the spike

Seven questions decide details of the design, and each has a fallback, so none can stop the project.

- [ ] Does PyIceberg `upsert` accept a `branch` argument in the pinned version?

  The API docs show `branch` on `append`. Fallback: merge in DuckDB in memory and write the result to the branch, or store accounts and transactions as appended versions.
- [ ] Do snapshot properties set on a PyIceberg append survive through Lakekeeper?

  Fallback: on start, the bronze writer reads the highest `offset` per partition from the bronze table itself.
- [ ] Debezium Server or Kafka Connect as the Debezium runtime?

  Pick the one with fewer containers that still delivers transaction metadata to Redpanda.
- [ ] Does Debezium’s transaction metadata arrive with usable per-table event counts?

  Fallback: treat a ledger transaction as complete when its row has status `posted` or `failed` and a later LSN has been seen on the postings topic.
- [ ] Can PyIceberg publish three tables in one catalog commit through Lakekeeper?

  If yes, publishing becomes atomic and the consistency caveat in the README goes away.
- [ ] Can DuckDB read a named branch through the catalog?

  Fallback, and the current assumption: audit queries run over PyIceberg Arrow scans by snapshot id.
- [ ] How much memory does the full stack need, and how long does it take to start?

  This sets whether end-to-end tests fit on a standard GitHub Actions runner.

## Out of scope for the MVP

These are left out on purpose, and the README lists them as possible extensions:

- An orchestrator such as Dagster or Airflow. The CLI and a loop are enough.
- dbt models and a gold layer. The README shows example queries instead.
- A stream processor, Grafana dashboards and Prometheus metrics.
- An MCP server that lets an agent read audit runs and incident reports. This is the most natural follow-up project.
- Authentication, multiple tenants, currency conversion, fees, and authorize-then-capture flows.
- Kubernetes, cloud deployment and load benchmarks.
