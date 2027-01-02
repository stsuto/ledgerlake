# Study notes

One note per component: what it does, how the code does it, why it is built this way, and what an interviewer may ask. The notes are for the owner, who did not write the code and has to explain it.

[SPEC.md](../../SPEC.md) says what must hold. The [decision records](../adr/README.md) say what was chosen and what was rejected. These notes explain the result. If a note and the code disagree, the code is right and the note is a bug.

## Follow one journal entry

This is the reading order. Take a card payment of 100.00 EUR. The seeder writes it as one capture: one entry, three lines and three changed account balances, in one database transaction.

1. **Postgres accepts it.** At commit, a trigger checks that debits equal credits. [01](01-source-schema.md) has the tables and rules, [02](02-seeder-and-faults.md) the program that writes to them.
2. **Debezium reads it from the database's log.** The transaction becomes seven change events and two markers. The second marker says how many events there were. [03](03-change-capture.md)
3. **Kafka keeps them,** in one topic per table and one for the markers. [04](04-kafka.md)
4. **The bronze writer copies every message into an Iceberg table,** each Kafka position exactly once. [05](05-bronze-writer.md), and [06](06-storage-and-catalog.md) for what an Iceberg table is.
5. **A run puts the transaction back together.** It counts the events against the marker and drops repeated ones. [07](07-assembly.md)
6. **The run knows how far to read,** because it wrote a row of its own into Postgres first and waits for it to arrive. [08](08-checkpoint.md)
7. **It writes the rows to a branch,** where no reader sees them, and moves the published tables only if every check passes. [09](09-run-and-publish.md) has the steps, [10](10-contracts-and-audit-gate.md) the checks.
8. **If the entry is broken,** it goes to quarantine, or it blocks the run until a person decides. [11](11-quarantine-resolve-and-reports.md)
9. **You read the result with SQL.** [12](12-duckdb-and-queries.md)

[13](13-stack-tests-and-ci.md) is about everything around it: how the stack starts, and how each claim is tested.

With little time, read 05, 07, 08 and 09. They hold the four ideas that the project is about: offsets inside the commit, whole transactions, a comparison at an exact point, and a publish that can be finished after a crash.

## Components

| Component | Code | Decision records | Note |
| --- | --- | --- | --- |
| Source schema | [source/schema/](../../source/schema/) | [0002](../adr/0002-source-schema-from-payment-ledger-recon.md), [0003](../adr/0003-source-setup-test-databases-and-tool-pins.md) | [01](01-source-schema.md) |
| Seeder and faults | [source/seeder/](../../source/seeder/) | [0004](../adr/0004-seeder-design.md), [0017](../adr/0017-late-lines-a-changed-type-and-a-deleted-line.md) | [02](02-seeder-and-faults.md) |
| Change capture | [application.properties](../../infra/debezium/application.properties), [setup.py](../../source/schema/setup.py) | [0001](../adr/0001-spike-pinned-versions-and-answers.md), [0005](../adr/0005-the-stack-and-dev-up.md), [0017](../adr/0017-late-lines-a-changed-type-and-a-deleted-line.md) | [03](03-change-capture.md) |
| Kafka | [topics.py](../../lake/topics.py), [compose.yaml](../../compose.yaml) | [0001](../adr/0001-spike-pinned-versions-and-answers.md), [0006](../adr/0006-bronze-writer.md) | [04](04-kafka.md) |
| Bronze writer | [lake/bronze/](../../lake/bronze/) | [0006](../adr/0006-bronze-writer.md) | [05](05-bronze-writer.md) |
| Object storage, catalog, tables | [setup.py](../../lake/setup.py), [tables.py](../../lake/tables.py), [catalog.py](../../lake/catalog.py) | [0001](../adr/0001-spike-pinned-versions-and-answers.md), [0005](../adr/0005-the-stack-and-dev-up.md) | [06](06-storage-and-catalog.md) |
| Assembly | [assembly.py](../../lake/applier/assembly.py), [bronze_reader.py](../../lake/applier/bronze_reader.py), [silver_rows.py](../../lake/applier/silver_rows.py) | [0007](../adr/0007-assembling-source-transactions.md), [0016](../adr/0016-two-source-transactions-with-one-id.md) | [07](07-assembly.md) |
| Checkpoint | [checkpoint.py](../../lake/applier/checkpoint.py) | [0009](../adr/0009-checkpoint-and-source-consistency.md) | [08](08-checkpoint.md) |
| Run, publish, recovery, lock | [run.py](../../lake/applier/run.py), [publish.py](../../lake/applier/publish.py), [run_records.py](../../lake/applier/run_records.py), [lock.py](../../lake/applier/lock.py), [branches.py](../../lake/applier/branches.py) | [0008](../adr/0008-run-audit-and-publish.md), [0010](../adr/0010-one-run-at-a-time-and-recovery.md) | [09](09-run-and-publish.md) |
| Row contracts and audit gate | [contracts.py](../../lake/applier/contracts.py), [validate.py](../../lake/applier/validate.py), [gate.py](../../lake/audit/gate.py), [checks/](../../lake/audit/checks/) | [0011](../adr/0011-row-contracts-and-illegal-changes.md), [0012](../adr/0012-the-audit-gate-and-the-quarantined-set.md) | [10](10-contracts-and-audit-gate.md) |
| Quarantine, `resolve`, incident reports | [quarantine.py](../../lake/applier/quarantine.py), [resolve.py](../../lake/applier/resolve.py), [incident.py](../../lake/audit/incident.py), [findings.py](../../lake/audit/findings.py), [reproduce.py](../../lake/audit/reproduce.py) | [0013](../adr/0013-incident-reports.md), [0014](../adr/0014-quarantine-and-resolve.md) | [11](11-quarantine-resolve-and-reports.md) |
| DuckDB and queries | [duckdb_extensions.py](../../lake/duckdb_extensions.py), [query.py](../../lake/query.py) | [0001](../adr/0001-spike-pinned-versions-and-answers.md), [0005](../adr/0005-the-stack-and-dev-up.md), [0008](../adr/0008-run-audit-and-publish.md), [0015](../adr/0015-the-demo-and-looking-at-the-lake.md) | [12](12-duckdb-and-queries.md) |
| Stack, command line, tests, CI | [stack.py](../../lake/stack.py), [cli.py](../../lake/cli.py), [demo.py](../../lake/demo.py), [compose.yaml](../../compose.yaml), [tests/](../../tests/), [ci.yaml](../../.github/workflows/ci.yaml) | [0003](../adr/0003-source-setup-test-databases-and-tool-pins.md), [0005](../adr/0005-the-stack-and-dev-up.md), [0015](../adr/0015-the-demo-and-looking-at-the-lake.md) | [13](13-stack-tests-and-ci.md) |

## What not to claim

- This is not a payment processor. It holds no card data and claims no conformance with any payment standard.
- It is not a production system: one machine, local passwords, one Kafka broker, a catalog without authentication.
- "Exactly once" is meant per Kafka position in bronze, and per source change in silver. Say which one you mean.
- Publishing is three commits, not one. [09](09-run-and-publish.md) explains why that is safe and what a reader has to do.

## Before you try the commands

Each note ends with commands to run. Most need a stack with some data in it. If you have no `.env` yet, copy `.env.example` to `.env` first.

```powershell
uv run ledgerlake dev up
uv run ledgerlake dev seed --seed 1 --operations 20
uv run ledgerlake run
```

`uv run ledgerlake dev down` removes the stack and all its data.
