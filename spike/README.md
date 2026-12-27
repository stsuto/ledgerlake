# Milestone 0 spike

Throwaway code that answers the ten open questions of `SPEC.md` 0.3 by running the real components. The answers, with the output they rest on, are in `docs/adr/0001-spike-pinned-versions-and-answers.md`. Nothing here is imported by later milestones.

## What is here

| Path | Purpose |
| --- | --- |
| `compose.yaml` | Postgres (source and catalog), Kafka, Silo, Lakekeeper and Debezium Server, all pinned |
| `.env.example` | Host ports and local-only passwords. Copy to `.env` |
| `debezium/application.properties` | Debezium Server configuration |
| `sql/` | The source schema, adapted from `docs/review/recon-schema/V3__ledger.sql` |
| `steps/` | One script per step; each prints what it found |
| `out/` | The output of the run of 2026-12-27 on the owner's machine |
| `pyproject.toml`, `uv.lock` | Pinned Python packages for the spike only |

## Run it yourself

From this folder, in PowerShell or a POSIX shell. You need Docker Desktop and `uv`. The whole sequence takes about five minutes after the images are pulled.

```text
Copy-Item .env.example .env            # cp .env.example .env on Linux
uv run --env-file .env python steps/s06_measure.py start
uv run --env-file .env python steps/s02_capture.py
uv run --env-file .env python steps/s03_bronze.py
uv run --env-file .env python steps/s04_branch_publish.py
uv run --env-file .env python steps/s05_kill_debezium.py
uv run --env-file .env python steps/s06_measure.py memory
docker compose --profile capture down -v
```

`s06_measure.py start` needs a stopped stack. It does three things and times each: `docker compose up -d --wait`, `steps/s01_setup.py`, and `docker compose --profile capture up -d debezium`. You can run those three by hand instead.

Each step exits non-zero when one of the answers it checks fails. The last command removes every volume. Always remove them together: the offsets stored in the bronze table refer to the events in Kafka's volume.

| Step | Shows |
| --- | --- |
| `s01_setup.py` | Roles, schema, publication and slot, topics, warehouse, and only then the first rows |
| `s02_capture.py` | What Debezium delivers for an ordinary entry and for two injected faults; transaction markers and their counts; which constraints a `replica` session still obeys; which role may lock |
| `s03_bronze.py` | Events appended to an Iceberg table together with their Kafka offsets; the offsets read back; the table read by DuckDB; the DuckDB extension files loaded by path |
| `s04_branch_publish.py` | Append and upsert to a branch, the publish step, two rejected conflicts, what goes wrong without the ancestor check, and why bronze has no commit retries |
| `s05_kill_debezium.py` | Debezium killed in the middle of a 200,000-line transaction, and the counts afterwards |
| `s06_measure.py` | Start time, memory of the stack and of everything in Docker, and (`images`) the digest and size of every pinned image |

## If a port is taken

Change it in `.env`. Ports are published on `127.0.0.1` only. `SILO_PORT` is special: Silo listens on that port inside its container as well, because the S3 address that Lakekeeper gives to clients (`http://silo.localhost:<port>`) must be the same from the host and from inside the compose network.
