# Ledgerlake

[![lint and types](https://img.shields.io/github/check-runs/stsuto/ledgerlake/main?nameFilter=lint%20and%20types&label=lint%20and%20types)](https://github.com/stsuto/ledgerlake/actions/workflows/ci.yaml)
[![unit, property and source tests](https://img.shields.io/github/check-runs/stsuto/ledgerlake/main?nameFilter=unit%2C%20property%20and%20source%20tests&label=unit%2C%20property%20and%20source%20tests)](https://github.com/stsuto/ledgerlake/actions/workflows/ci.yaml)
[![end-to-end and scenario tests](https://img.shields.io/github/check-runs/stsuto/ledgerlake/main?nameFilter=end-to-end%20and%20scenario%20tests&label=end-to-end%20and%20scenario%20tests)](https://github.com/stsuto/ledgerlake/actions/workflows/ci.yaml)

A small double-entry payments ledger in Postgres, whose every change is captured into an Iceberg lakehouse. No batch reaches the published tables until it passes contract, ledger-math and source-consistency checks. Everything runs on one machine, with open-source components and no cloud account.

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

![The demo: an unbalanced entry blocks the run, is looked at, resolved and quarantined](docs/demo/demo.gif)

*Parts of a real `dev demo`: scenarios 3 and 5. The output is unedited apart from what is left out, and waiting times are shortened.*

It is a portfolio and learning project about **correctness under failure**: duplicate delivery, crashes between commits and bad data are the features. It is not a payment processor, holds no card data and moves no real money.

## Quickstart

You need Docker Desktop (or Docker with Compose on Linux), git and [uv](https://docs.astral.sh/uv/). uv installs the right Python by itself. In PowerShell:

```powershell
git clone https://github.com/stsuto/ledgerlake.git
cd ledgerlake
Copy-Item .env.example .env
uv run ledgerlake dev demo
```

In bash, use `cp` for `Copy-Item`; the rest is the same. The demo starts the stack, writes traffic, plays the five scenarios below and checks the result of each one. It takes a few minutes, and longer the first time, when Docker downloads the images. The stack needs about 2 GiB of memory and the ports 5432, 8181, 9000 and 9092 on `127.0.0.1`. If one is taken, change it in `.env`.

The stack keeps running, so you can look around. What is published now:

```powershell
uv run ledgerlake query "SELECT code, currency, balance_minor FROM silver.accounts WHERE merchant_id IS NULL ORDER BY code, currency"
uv run ledgerlake query "SELECT entry_type, currency, count(DISTINCT e.id) AS entries, sum(l.amount_minor) AS debits_minor FROM silver.journal_entries AS e JOIN silver.journal_lines AS l ON l.entry_id = e.id WHERE l.side = 'DEBIT' GROUP BY ALL ORDER BY ALL"
```

What the runs did, and what is in quarantine and why:

```powershell
uv run ledgerlake query "SELECT seq, run_id, state, reason, lines_snapshot_id FROM ops.audit_runs ORDER BY seq"
uv run ledgerlake query "SELECT q.source_tx_id, q.rejected_by, q.reason, count(*) AS events FROM quarantine.rejected_events AS q JOIN ops.audit_runs AS r ON r.run_id = q.run_id AND r.state = 'complete' GROUP BY ALL"
```

Break something yourself, and see the next run stop and say why:

```powershell
uv run ledgerlake dev fault missing-counters
uv run ledgerlake run
```

The run names an incident report under `reports/incidents/`. It says what failed, which source transaction did it, and which command clears it. When you are done, this removes the containers and all their data:

```powershell
uv run ledgerlake dev down
```

## The five failures of the demo

| # | What goes wrong | What happens | Test |
| --- | --- | --- | --- |
| 1 | Every message is delivered twice, before the run that applies it and again after it | Bronze keeps every copy. Silver has each row once | [test_01](tests/scenarios/test_01_delivered_twice.py) |
| 2 | The bronze writer dies between its Iceberg commit and its next poll | The new writer reads its position from the table. No message is in bronze twice, and none is missing | [test_02](tests/scenarios/test_02_writer_killed.py) |
| 3 | An entry with debits of 100 and credits of 90 is in the source | The run is blocked, readers see nothing of it, and an incident report names the source transaction. A person clears it with `resolve` | [test_03](tests/scenarios/test_03_unbalanced_entry.py) |
| 4 | A journal line names an account that does not exist | Its source transaction goes to quarantine, and the rest is published | [test_04](tests/scenarios/test_04_malformed_row.py) |
| 5 | Somebody asks what the balances were at an earlier run | A time-travel query on that run's snapshot returns them | [test_05](tests/scenarios/test_05_query_the_past.py) |

## What it claims, and the test behind each claim

Each of these tests fails without the behaviour it names.

| Claim | How | Test |
| --- | --- | --- |
| A Kafka message lands in bronze exactly once, also when the writer is killed after its commit | The next offsets are stored in the same Iceberg commit as the rows, and a conflicting commit is never retried | `test_a_writer_killed_right_after_its_commit_leaves_no_duplicate_and_no_gap`, `test_of_two_writers_on_the_same_offsets_the_late_one_fails` |
| Source transactions are applied whole, once and in commit order, in whatever order their events arrive | Debezium's END markers say how many events belong to each transaction | `test_any_reordering_and_repetition_gives_the_same_silver_rows` |
| Readers never see a batch that failed a check | Each run writes to an Iceberg branch, and `main` moves only after the audit | `test_a_branch_is_invisible_until_it_is_published`, `test_an_unbalanced_entry_blocks_the_run_and_main_does_not_move` |
| A run killed at any step of a publish loses and repeats nothing | A `publishing` record is written first, and the next run finishes what it finds | `test_the_run_after_a_killed_one_loses_and_repeats_nothing` |
| A stale run cannot replace what a newer one published | An advisory lock, an ancestor check, and the catalog's own check of `main` | `test_a_stale_run_cannot_replace_what_another_run_published` |
| Silver is compared with Postgres at one exact point, without a grace period | Each run writes a checkpoint row under table locks, and the row travels through change capture like any other | `test_a_checkpoint_waits_for_a_writer_and_then_includes_its_rows`, `test_s1_still_finds_a_line_that_is_missing_besides_the_quarantine` |

Fifteen checks stand between a batch and its readers: five on contracts, eight on the ledger's own rules and two against the source. [SPEC.md](SPEC.md) lists them, and almost each one is a SQL file in [lake/audit/checks](lake/audit/checks). The three on single rows are in Python: C1 and C2 as Pydantic models in [contracts.py](lake/applier/contracts.py), C3 in [validate.py](lake/applier/validate.py).

## Known limits

- Publishing three tables is three commits. A reader that needs one consistent view reads the snapshot ids from the latest `complete` record in `ops.audit_runs`.
- Capture starts with an empty database. An existing one would need an initial snapshot, which is not supported.
- An account that a quarantined transaction touches stays degraded: its balance in silver differs from the source for good. A quarantined real transaction usually touches a platform account such as `BANK_CASH`, and check S2 then no longer covers that account.
- A silver table cannot be rolled back. There is time travel only.
- A publish that is rejected after its first table needs a person. This cannot happen while the run's lock holds.

Left out on purpose, and possible extensions: a ledger service with an API; capture from the database of `payment-ledger-recon`; rebuilding silver from bronze, which would clear a degraded account; publishing three tables in one catalog commit; an orchestrator; dbt models and a gold layer; a stream processor; dashboards and metrics; an MCP server for audit runs and incident reports; multiple tenants, currency conversion and holds; Kubernetes, a cloud deployment and load benchmarks. Illegal deletes, late topics and schema changes as scenarios come in the next milestone.

## Where to read on

| | |
| --- | --- |
| [SPEC.md](SPEC.md) | What it does and must do. The source of truth |
| [docs/learning](docs/learning/README.md) | One study note per component, in the order in which an entry travels |
| [docs/adr](docs/adr/README.md) | Why it is built this way, with the alternatives and how to break each decision |
| [docs/checkins](docs/checkins) | One note per milestone, which starts with what is missing |
| [source](source) | The source schema as SQL files, the seeder and the faults |
| [lake/bronze](lake/bronze), [lake/applier](lake/applier), [lake/audit](lake/audit) | The writer, the run and the checks |

The backend side of the same ledger, with an API, idempotent requests and an outbox, is a separate project, `payment-ledger-recon`.

To run the tests: `uv run ledgerlake dev test --fast` needs only Docker for one Postgres; `uv run ledgerlake dev test` also starts the whole stack twice, beside a running demo and without touching it.

## How it was built, and the licence

An AI agent, Claude, wrote the code and the documents, from a spec that I own and with a check-in after each milestone. A second agent, which wrote no feature code, tried to break each milestone, and its tests are in [tests/verification](tests/verification).

[MIT](LICENSE).
