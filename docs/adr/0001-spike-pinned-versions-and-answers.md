# ADR-0001: pinned versions and the answers of the spike

Date: 2026-12-27. Status: accepted for milestone 1; the owner reviews it with the M0 check-in.

The folder `spike/` that this record quotes was deleted in milestone 2, when the end-to-end test covered the same ground. It is in the history: `git show 0076675:spike/README.md`.

## 1. Context

Spec 0.3 chose every component from documentation and source reading. Nothing had been run. It left ten open questions that only the running components could settle, and it requires every version to be pinned.

The spike ran all of it on the owner's machine (Windows 11, Docker Desktop, engine 29.1.3). The code is in `spike/`, and the raw output of the final run, from an empty stack, is in `spike/out/`. Every output block below is copied from those files, and each question names the command that produced it. All commands run from the `spike` folder; `spike/README.md` has the full sequence.

The verifier agent then repeated the spike from a fresh clone and tried further failures. What it found is marked as the verifier's, because that output is not in `spike/out/`.

## 2. Options

The spike had to choose between real alternatives in seven places.

| Choice | Options | Taken | Why |
| --- | --- | --- | --- |
| Postgres version | 17.12, 18.7, 19.0. All are 17 or later, as the spec requires | 18.7 | 19.0 is a first release. 18.7 has `MAINTAIN` and `UNIQUE NULLS NOT DISTINCT`, and the first review found it among the versions Debezium 3.8 is tested with |
| Debezium runtime | Debezium Server; Kafka Connect | Debezium Server | One container, and question 3 passed: it delivers the transaction topic through its Kafka sink |
| How a client on the host reaches object storage | Run every client in a container; add a hosts-file entry; use a `*.localhost` name | `silo.localhost` | See "Other findings", item 1. It needs no change to the machine |
| Python version | 3.13, 3.14 | 3.13 | Every pinned package installed on it here. 3.14 was not tried |
| How the audit reads a branch | DuckDB through the catalog, by snapshot id; PyIceberg scan handed to DuckDB as Arrow | PyIceberg scan, as the spec assumed | Both work (question 7). The scan keeps the gate independent of the DuckDB Iceberg extension, which is awkward to pin (question 9) |
| Kafka data directory | Run the broker as root; a one-shot container that fixes the volume's owner | One-shot container | Keeps the image's own non-root user |
| Published ports | All interfaces; loopback only | Loopback (`127.0.0.1`) | The stack has local-only passwords and a catalog without authentication. Found by the verifier |

## 3. Decision

### Pinned versions

| Component | Version | Image digest (first 12 hex digits) or source | Size |
| --- | --- | --- | --- |
| Postgres (source and catalog database) | `postgres:18.7` | `sha256:6ffe8a1f493d` | 169 MB |
| Apache Kafka | `apache/kafka-native:4.4.0` | `sha256:11fde816adf3` | 58 MB |
| Silo | `pgsty/silo:RELEASE.2026-12-26T00-00-00Z` | `sha256:4689ceceda2a` | 64 MB |
| Lakekeeper | `quay.io/lakekeeper/catalog:v0.15.3` | `sha256:44c71546537d` | 84 MB |
| Debezium Server | `quay.io/debezium/server:3.8.0.Final` | `sha256:a3628b185dcf` | 915 MB |
| Python | 3.13 (3.13.3 on this machine) | `requires-python` in `spike/pyproject.toml` | |
| PyIceberg | 0.12.0 | PyPI, with the `pyarrow` extra | |
| PyArrow | 27.0.0 | PyPI | |
| DuckDB | 2.0.1 | PyPI | |
| DuckDB `iceberg` extension | `f979b5b28a` | DuckDB `core` repository, for DuckDB 2.0.1 | |
| confluent-kafka | 2.16.2 (librdkafka 2.16.0) | PyPI | |
| psycopg | 3.3.11 | PyPI, with the `binary` extra | |
| uv | 0.13.1 | on this machine | |

Pins added after the spike: the development tools and the CI actions of milestone 1 are in ADR-0003, those of milestone 2 in ADR-0005. Pydantic 2.14.4 became a direct dependency in milestone 3b, for the row contracts (ADR-0011); it was in the lock file before, through PyIceberg.

The digests and sizes are in `spike/out/s06_images.txt`, from `uv run --env-file .env python steps/s06_measure.py images`. Sizes are as `docker image inspect` reports them. `docker image ls` shows the unpacked size, which is larger: 2.24 GB for Debezium Server. All 31 resolved Python packages are locked in `spike/uv.lock`.

The registries were queried on 2026-12-27. They confirm the first review's findings: `minio/minio` on Docker Hub returns 404, the `minio/minio` and `redpanda-data/redpanda` repositories on GitHub are archived, and `pgsty/silo` and `lakekeeper/lakekeeper` are active.

### The ten questions

Every question is settled, and no fallback is needed.

**1. Does PyIceberg `upsert` accept a `branch` argument? Yes.**

Command: `uv run --env-file .env python steps/s04_branch_publish.py`

```text
upsert(branch='audit_run2'): rows_updated=1, rows_inserted=1
audit_run2: [{'id': 1, 'code': 'BANK_CASH', 'balance_minor': 0}, {'id': 2, 'code': 'FEE_REVENUE', 'balance_minor': 500}, {'id': 3, 'code': 'SUSPENSE', 'balance_minor': 70}]
main:       [{'id': 1, 'code': 'BANK_CASH', 'balance_minor': 0}, {'id': 2, 'code': 'FEE_REVENUE', 'balance_minor': 0}]
```

One row was updated and one inserted on the branch, and `main` kept the old value.

**2. Do snapshot properties survive through Lakekeeper? Yes.**

Command: `uv run --env-file .env python steps/s03_bronze.py`

```text
created bronze.cdc_events at s3://ledgerlake/warehouse/01a2b9a9-2c3c-7232-9192-934719eb35dc
offsets stored in the latest snapshot: none (the table is empty)
appended 34 rows as batch 2fbd582168654dc0988c7b5600e5f5f0
```
```text
snapshot 9120113083405682186, operation append
ledgerlake.offsets = {"ledger.public.accounts/0": 17, "ledger.public.journal_entries/0": 3, "ledger.public.journal_lines/0": 6, "ledger.public.source_checkpoints/0": 0, "ledger.transaction/0": 8}
table property commit.retry.num-retries = 0
```
```text
ledgerlake.offsets = {"ledger.public.accounts/0": 17, "ledger.public.journal_entries/0": 3, "ledger.public.journal_lines/0": 6, "ledger.public.source_checkpoints/0": 0, "ledger.transaction/0": 8}
```
```text
offsets stored in the latest snapshot: {'ledger.public.accounts/0': 17, 'ledger.public.journal_entries/0': 3, 'ledger.public.journal_lines/0': 6, 'ledger.public.source_checkpoints/0': 0, 'ledger.transaction/0': 8}
no new events: nothing appended
rows in bronze: 34, distinct (topic, partition, offset): 34
```

The offsets were read back through a new catalog connection and again from Lakekeeper's REST API without PyIceberg. The second batch started from them and found nothing new.

**3. Does Debezium Server deliver the transaction topic through its Kafka sink? Yes.**

Command: `uv run --env-file .env python steps/s02_capture.py`

```text
ledger.public.accounts: 17 messages
ledger.public.journal_entries: 3 messages
ledger.public.journal_lines: 6 messages
ledger.public.source_checkpoints: 0 messages
ledger.transaction: 8 messages
```

Eight markers are a BEGIN and an END for each of four committed transactions. The transaction that was rolled back in part C produced no marker and no event.

**4. Are the event counts in the END marker usable, and do they stay right when Debezium is killed in the middle of a source transaction? Yes to both.**

Commands: `uv run --env-file .env python steps/s02_capture.py`, then `uv run --env-file .env python steps/s05_kill_debezium.py`.

Counts for three transactions, from `s02_capture.py`:

```text
  balanced: BEGIN id=764:29756368  END id=764:29758760  event_count=5
    declared per table: {'public.journal_lines': 2, 'public.journal_entries': 1, 'public.accounts': 2}
    seen in topics:     {'public.accounts': 2, 'public.journal_entries': 1, 'public.journal_lines': 2}  -> MATCH
  unbalanced: BEGIN id=766:29759104  END id=766:29760672  event_count=5
    declared per table: {'public.journal_lines': 2, 'public.journal_entries': 1, 'public.accounts': 2}
    seen in topics:     {'public.accounts': 2, 'public.journal_entries': 1, 'public.journal_lines': 2}  -> MATCH
  missing_account: BEGIN id=767:29760728  END id=767:29762096  event_count=4
    declared per table: {'public.journal_lines': 2, 'public.journal_entries': 1, 'public.accounts': 1}
    seen in topics:     {'public.accounts': 1, 'public.journal_entries': 1, 'public.journal_lines': 2}  -> MATCH
END marker LSNs in topic order: rising = True (4 markers)
a full END marker: {'status': 'END', 'id': '767:29762096', 'event_count': 4, 'data_collections': [{'data_collection': 'public.journal_lines', 'event_count': 2}, {'data_collection': 'public.journal_entries', 'event_count': 1}, {'da ...
```

The kill, from `s05_kill_debezium.py`:

```text
=== one source transaction: an entry with 200,000 lines and two account updates
committed txid 780: 200,003 events expected (1 entry, 200,000 lines, 2 account updates)
=== kill
docker kill sent when 69,356 of 200,000 line events were in Kafka
END marker of txid 780 in Kafka at the kill: False
=== restart
END marker arrived: id=780:96374712 event_count=200,003
declared per table: {'public.journal_lines': 200000, 'public.journal_entries': 1, 'public.accounts': 2}
=== what is in Kafka for this transaction
  ledger.public.accounts: 2 messages, 2 distinct (primary key, LSN), 0 repeated
  ledger.public.journal_entries: 1 messages, 1 distinct (primary key, LSN), 0 repeated
  ledger.public.journal_lines: 200,896 messages, 200,000 distinct (primary key, LSN), 896 repeated
distinct events: 200,003   END event_count: 200,003   expected: 200,003
distinct == event_count == expected: True
total_order runs from 1 to 200,003; distinct values 200,003
markers for this transaction: {'BEGIN': 1, 'END': 1}
=== the stream continues: one ordinary transaction after the restart
txid 781: END event_count=5 (5 expected: 1 entry, 2 lines, 2 account updates)
```

After the kill Debezium sent 896 line events a second time. The number varies: other runs repeated between 0 and 2,048 events. The END marker still counted 200,003, and that is the number of distinct (primary key, LSN) events. This is why the spec's completeness rule counts distinct events and not messages.

The same output confirms two details the spec relies on (F8, F34): the marker id is the transaction id, a colon and an LSN; and the LSN of END markers rises in topic order. A data event carries a different LSN in its own `transaction.id`:

```text
  source.txId=764 source.lsn=29757280
  transaction={'id': '764:29757280', 'total_order': 2, 'data_collection_order': 1}
```

**5. Does the publish step reject a conflict? Yes, at both levels.**

Command: `uv run --env-file .env python steps/s04_branch_publish.py`

```text
run A published: main ids [1, 2, 3, 10]
run B rejected by the ancestor check: main (134735131508408097) is not an ancestor of the target (2273655217882112828)
main ids after the rejection: [1, 2, 3, 10]
```
```text
run D rejected by the catalog: CommitFailedException: CatalogCommitConflicts: CatalogCommitConflicts, context: { expected: 134735131508408097, found: 1460727686742180333 } => Requirement failed: Branch or tag `main`'s snapshot has ...
main ids after the rejection: [1, 2, 3, 10, 30]
```

Part 1 is our ancestor check. Part 2 is the catalog: the commit carries "`main` is still the snapshot I loaded" as a requirement, and Lakekeeper refused it. PyIceberg does not retry a commit that only moves a reference, whatever `commit.retry.num-retries` says; the verifier removed the setting and the publish was rejected in the same way. The setting matters for appends, which is the bronze writer's case:

```text
commit.retry.num-retries = 0: second writer rejected (CatalogCommitConflicts: CatalogCommitConflicts => Requiremen...); ids in the table: [0, 1]
commit.retry.num-retries = default (4): second writer ACCEPTED; ids in the table: [0, 0, 1, 1]
```

With the default of four retries, a second writer with the same stale table state appended the same two rows again. With no retries it was rejected (F9).

The same step shows what the check prevents (F3). Without it, PyIceberg 0.12.0 accepts a stale snapshot and published rows vanish:

```text
main ids before: [1, 2, 3, 10, 30]
main ids after set_current_snapshot(run B's snapshot) with no check: [1, 2, 3, 20]
rows that silently disappeared from main: [10, 30]
```

It also shows why a run writes only to a branch it has just created:

```text
append to a branch that does not exist: new snapshot 6299415224978826795, parent = None, ids [99]
```

**6. Does an empty append create a first snapshot through Lakekeeper? Yes.**

Command: `uv run --env-file .env python steps/s04_branch_publish.py`

```text
new table: current snapshot = None
after an append of 0 rows, reloaded from the catalog: current snapshot = 7407702689300841620
  operation=append, total-records=0
```

**7. Can DuckDB read a snapshot that exists only on a branch, by snapshot id? Yes.**

Command: `uv run --env-file .env python steps/s04_branch_publish.py`

```text
main, through the catalog:
┌───────┬─────────────┬───────────────┐
│  id   │    code     │ balance_minor │
│ int64 │   varchar   │     int64     │
├───────┼─────────────┼───────────────┤
│     1 │ BANK_CASH   │             0 │
│     2 │ FEE_REVENUE │             0 │
└───────┴─────────────┴───────────────┘
AT (VERSION => 6730166979419303037), the head of audit_run2:
┌───────┬─────────────┬───────────────┐
│  id   │    code     │ balance_minor │
│ int64 │   varchar   │     int64     │
├───────┼─────────────┼───────────────┤
│     1 │ BANK_CASH   │             0 │
│     2 │ FEE_REVENUE │           500 │
│     3 │ SUSPENSE    │            70 │
└───────┴─────────────┴───────────────┘
the fallback: a PyIceberg scan by snapshot id, handed to DuckDB as an Arrow table:
┌───────┬────────┐
│ rows  │ total  │
│ int64 │ int128 │
├───────┼────────┤
│     3 │    570 │
└───────┴────────┘
published run 2: main ids [1, 2, 3]
```

`AT (VERSION => <snapshot id>)` returned the branch's rows while `main` still had the old ones. The fallback also works. The audit keeps using the PyIceberg scan (see section 2).

**8. With the slot created before the first write and `snapshot.mode=no_data`, does Debezium capture every row? Under `session_replication_role = replica`, are rows still captured, and do `CHECK` and `UNIQUE` still hold? Yes to all three.**

Commands: `uv run --env-file .env python steps/s06_measure.py start`, which runs `steps/s01_setup.py` and then starts Debezium, and `uv run --env-file .env python steps/s02_capture.py`.

The slot was created while `accounts` was empty, the twelve platform accounts were inserted next, and Debezium was started only after that:

```text
slot ledgerlake: created as ledger_cdc at ('ledgerlake', '0/1C5FBC8')
rows in accounts when the slot was created: 0
```
```text
accounts: inserted 12 platform accounts, after the slot
```
```text
first accounts event: op=c snapshot=false code=PROCESSOR_RECEIVABLE currency=EUR txId=762 lsn=29752552
ops seen on accounts: {'c': 12, 'u': 5}
```

The first event is a create (`op=c`), not a snapshot read, for a row written before Debezium existed.

The `replica` session:

```text
UNIQUE (business_key) still enforced: duplicate key value violates unique constraint "journal_entries_business_key_key"
CHECK (currency) still enforced: new row for relation "journal_entries" violates check constraint "journal_entries_currency_check"
unbalanced entry (debit 100, credit 90) committed, txid 766: the balance trigger did not fire
line on account id -1 committed, txid 767: the foreign key did not fire
```
```text
rejected at commit: L1: journal entry f466c3ee-72ae-4380-85a1-630698d684bd is not balanced: debits 100 and credits 90
```

Both injected transactions are in the count table under question 4, so they were captured.

**9. How is DuckDB's Iceberg extension pinned? Not by a version number. By keeping the extension files and their checksums.**

Command: `uv run --env-file .env python steps/s03_bronze.py`

```text
┌─────────┬────────────┐
│ duckdb  │ source_id  │
│ varchar │  varchar   │
├─────────┼────────────┤
│ v2.0.1  │ 8d78114e90 │
└─────────┴────────────┘
┌────────────────┬───────────────────┬────────────────┬───────────────────┐
│ extension_name │ extension_version │ installed_from │   install_mode    │
│    varchar     │      varchar      │    varchar     │      varchar      │
├────────────────┼───────────────────┼────────────────┼───────────────────┤
│ avro           │ 4176191c96        │ core           │ REPOSITORY        │
│ httpfs         │ f71cfdb4bf        │ core           │ REPOSITORY        │
│ iceberg        │ f979b5b28a        │ core           │ REPOSITORY        │
│ json           │ v2.0.1            │                │ STATICALLY_LINKED │
│ parquet        │ v2.0.1            │                │ STATICALLY_LINKED │
└────────────────┴───────────────────┴────────────────┴───────────────────┘
```
```text
httpfs f71cfdb4bf: sha256 2e8e602284d6d0ba..., 52,855,830 bytes, loaded by path
avro 4176191c96: sha256 a76881841a33f673..., 1,207,830 bytes, loaded by path
iceberg f979b5b28a: sha256 ebf9ba378920a71a..., 49,813,526 bytes, loaded by path
with automatic install and load switched off, the files loaded by path read 34 rows from bronze
```

The extension's version is a git hash. DuckDB's documentation calls that the "unstable" format, where a new build can be published at any time, and the download address contains only the DuckDB version and the platform. The verifier tried `INSTALL iceberg VERSION 'f979b5b28a'` on a fresh install and got HTTP 404.

What does work, as the second block shows: the three extension files that are already on disk load by path in a connection that may neither download nor auto-load anything. A file with a recorded checksum is therefore a real pin. Where the project keeps those files is a question for the owner in the M0 check-in, because they are 100 MB of binaries per platform.

The gate does not depend on the extension at all (section 2). Only reading published tables through the catalog does.

**10. How much memory does the full stack need, and how long does it take to start? About 1.6 GiB when busy, and between 20 and 70 seconds.**

Commands: `uv run --env-file .env python steps/s06_measure.py start` on a stopped stack, and `uv run --env-file .env python steps/s06_measure.py memory` after step 5.

```text
docker compose up -d --wait (six services healthy): 9.4 s
s01_setup.py (roles, schema, slot, topics, warehouse, first rows): 2.3 s
Debezium Server, from start to streaming: 9.0 s
total, from nothing to a capturing stack: 20.7 s
```
```text
=== memory of the spike's containers
ledgerlake-spike-catalog-db-1        126.8MiB
ledgerlake-spike-debezium-1          797.8MiB
ledgerlake-spike-kafka-1             259.2MiB
ledgerlake-spike-lakekeeper-1        29.52MiB
ledgerlake-spike-silo-1              154MiB
ledgerlake-spike-source-db-1         184.3MiB
spike stack total                    1552 MiB
=== everything running in Docker on this machine
30 containers use 5324 MiB of the 15781 MiB given to Docker
```

The start time varies a lot on this machine, with the images already pulled: the builder's four runs took between 20.7 and 34.2 seconds, of which only the last is in `spike/out/`, and the verifier's run took 69.7 seconds. The memory figures were taken after the 200,000-line transaction, so they are a busy state; the verifier measured about 810 MiB on a lightly used stack. Debezium Server is more than half of the memory and of the image size.

The stack fits beside the owner's other containers without stopping any of them. By these numbers it should also fit a standard GitHub runner (16 GB of memory, 14 GB of disk), but that is arithmetic: nothing has run on Linux yet.

### One more check: the role for the checkpoint

Spec 0.3 removed this question because the Postgres documentation answers it. The spike ran it anyway:

```text
ledger_run: LOCK TABLE ... IN SHARE MODE succeeded
ledger_app: permission denied for table journal_entries
```

### Other findings

1. **The S3 address must be the same from the host and from inside the compose network.** Lakekeeper returns the warehouse's S3 endpoint to every client, and PyIceberg lets that value override the client's own setting (read in the 0.12.0 source). An address such as `http://silo:9000` works for Lakekeeper and fails on the host. The spike uses `http://silo.localhost:<port>`: the name is a network alias of the Silo container, and on the host `*.localhost` resolves to `127.0.0.1`. Silo therefore listens on the same port inside the container as outside.
2. **The Kafka image has no data directory and runs as uid 1000.** A named volume is created owned by root and the broker fails with `AccessDeniedException`. A one-shot container changes the owner first.
3. **The Postgres 18 image keeps its data under `/var/lib/postgresql`,** not `/var/lib/postgresql/data`. The volume is mounted there.
4. **A redirected stdout on Windows uses the ANSI code page** and cannot print DuckDB's table borders. The scripts set UTF-8 on stdout.
5. **A transaction that rolls back produces no marker,** so the applier never sees it.
6. **PyArrow creates a bucket only with `allow_bucket_creation=True`.**
7. **Debezium Server needs about 10 seconds to start streaming,** and `s02` therefore waits for the END marker it expects, with a limit.
8. **On Windows, `localhost` resolves to `::1` first.** With the ports published on `127.0.0.1` only, the Kafka client failed and every other client stalled for seconds. Host clients and Kafka's advertised address use `127.0.0.1`.
9. **Each step exits non-zero when one of the answers it checks fails.** The first version only printed the failure; the verifier showed that `s04` still exited 0 with the ancestor check removed. The checks cover the answers in this record. They are not a test suite.

### What the verifier added

These come from the verifier's own runs in a fresh clone. The output is in its report, not in `spike/out/`.

| Tried | Result |
| --- | --- |
| The whole spike from a clean clone | All ten answers reproduced |
| The conflict and kill steps, 20 times each | Both conflicts rejected every time; the counts agreed every time |
| Debezium started with no slot | **Debezium created the slot itself.** The twelve platform accounts never reached Kafka, and nothing reported an error |
| A wrong `slot.name` | Debezium created a second slot under that name. `s02` then failed because no END marker arrived, so this run did not lose rows silently |
| Debezium killed three times in one transaction | Counts right |
| A graceful `docker stop` in the middle of a transaction | Counts right |
| Debezium killed and its offset file deleted | Counts right, but **two BEGIN markers** for the transaction |
| The source Postgres killed mid-stream | No repeated events, counts right |
| Overlapping transactions, the first to start committing last | END markers arrive in commit order, with rising LSNs |
| The ancestor check removed | The stale run was published and rows disappeared |
| The snapshot properties removed | The second bronze batch failed |

Two of these change what later milestones must do. A missing slot loses rows silently: the only trace in Debezium's log is an INFO line saying that it is creating the slot. A misnamed slot would do the same if Debezium were already streaming when the rows are written. Milestone 2 therefore needs a check that the configured slot existed before Debezium started. Debezium's log also names an "offset mismatch strategy", `no_validation` by default, under which "slot recreation is not detected"; that setting is worth reading up on for the same check. And a transaction can have more than one BEGIN marker, so nothing may count BEGIN markers; the spec's completeness rule already uses only the END marker.

## 4. Consequences

- Milestone 1 can start from these pins. The root `pyproject.toml` takes the package versions from `spike/pyproject.toml`.
- `SILO_PORT` is not a free choice of host port like the others: it is also the port inside the container. `.env.example` says so.
- The fallbacks of questions 1, 2, 3, 4, 6, 7 and 8 are not needed and were not built.
- The DuckDB extension can change under a pinned DuckDB version. Pinning it means keeping the files and checking their checksums.
- Debezium Server's memory is not capped. Milestone 2 should set a heap limit and measure again.
- Harder: nothing here has run on Linux. The `silo.localhost` name, the volume owner and the timings were seen on Docker Desktop for Windows only. The first CI job that starts the stack, in milestone 2, is where that is found out.

Not covered by the spike, on purpose or by its limits:

- The kill experiment picks its moment by watching the topic. It passed in every run, four by the builder and more than twenty by the verifier, but only the last builder run is in `spike/out/`. It is not a repeatable test; the crash tests of milestones 2 and 3a are.
- The builder tried one kind of kill. The verifier tried four more (see above). A wrong publication name was not tried by either.
- The bronze step is one batch in a script. The real writer, its exit paths and two writers at once are milestone 2.
- In the spike `ledger_owner` shares the superuser's password, and the `replica` sessions run as `postgres`.
- The SeaweedFS and Kafka Connect alternatives were not run.

## 5. How to break it

The spike exists to break the design's assumptions before code is built on them. Each of these was tried, and `spike/out/` shows the result:

- A stale run publishes after another run: rejected by the ancestor check (`s04`, question 5 part 1).
- `main` moves between a run's load and its commit: rejected by the catalog (`s04`, question 5 part 2).
- The same publish without the ancestor check: two published rows disappear silently (`s04`). This is the failure the check prevents.
- Debezium killed in the middle of a transaction: events repeat, counts stay right (`s05`).
- A writer bypasses the triggers: the row is captured like any other (`s02`), which is what lets the lake see it.

The tests that keep these true are in later milestones: two writers and the writer kill in milestone 2, the publish crash tests and the lost lock in milestone 3a.

## 6. Interview questions

1. **Why is there a spike before any feature code?** Every tool choice came from documentation. Three such claims in the first draft were wrong. Running each one removes that risk before anything depends on it.
2. **How do you know a source transaction has fully arrived?** Debezium's END marker carries the event count per table. The transaction is complete when that many distinct (table, primary key, LSN) events are in bronze. Distinct, because after a restart Debezium sends some events twice.
3. **What stops two runs from overwriting each other's publish?** Three layers: a lock so only one run is active, an ancestor check before `main` moves, and the catalog's own requirement that `main` is still the snapshot the run loaded. The spike provoked the second and the third.
4. **Why does Silo's address end in `.localhost`?** The catalog hands one S3 address to every client. A name that resolves to the container inside the network and to loopback on the host is the only address that works for both without editing the machine.
5. **Why not an initial snapshot?** The replication slot is created before the first row is written, so the log already holds every row. The spike shows the first rows arriving as ordinary creates.
