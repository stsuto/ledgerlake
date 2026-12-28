# ADR-0005: the compose stack, `dev up`, and how the bronze writer reaches object storage

Date: 2026-12-28. Status: accepted for milestone 2; the owner reviews it with the M2 check-in.

## 1. Context

The spec gives the order in which `dev up` sets the stack up. It leaves open where the bronze writer runs, how it reaches object storage from there, what `dev up` does when the replication slot is gone, and how the tests get a stack. It also asks for a heap limit on Debezium, a new memory measurement, and a look at Debezium's offset mismatch strategy.

## 2. Options

**Where the bronze writer runs**

- **A. A background process on the host.** No image to build, but starting, finding and stopping a detached process differs between Windows and Linux.
- **B. A container in the compose file, built from this repository.** Docker starts, restarts and stops it like everything else.

**How that container reaches Silo at `http://silo.localhost:<port>`**

- **A. Docker's DNS alias, as Lakekeeper does.** Tried, and it does not work for PyArrow. Its S3 client uses libcurl, which resolves every `*.localhost` name to loopback without asking DNS:

  ```text
  curlCode: 7, Could not connect to server; Details: Failed to connect to silo.localhost:9900 after 0 ms
  ```

- **B. Another S3 client for the writer only.** One more dependency, and two clients to understand.
- **C. Share Silo's network namespace** (`network_mode: "service:silo"`). Loopback is then Silo itself. Tried with the same script: it works.

**What `dev up` does when the slot is missing**

- **A. Create it whenever it does not exist.** Simple, and wrong once there are rows: a new slot starts at the current position.
- **B. Create it only while the source has no rows; otherwise stop.**

**How the tests get a stack**

- **A. The developer's own stack.** Fast, but a test run would delete that stack's data, or depend on it.
- **B. A stack of their own, with its own project name and free ports,** started once per test session.

## 3. Decision

**B, C, B and B.**

- `lake/stack.py` holds the seven steps in one list, in the order of the spec. Steps 6 and 7 each check for the slot. Step 7 reads the slot's name from Debezium's own configuration file, so a wrong name there is caught too.
- The writer's container has `restart: on-failure:5`. The writer exits on any commit error by design, so something must start it again; a limit keeps a permanent fault visible. It also has `init: true`: Python as process 1 would ignore a `docker stop` during its first second, before its signal handler exists (found by the verifier).
- `lake/settings.py` reads `.env`, and the process environment wins, as in Docker Compose. `COMPOSE_PROJECT_NAME` is one of the settings. The test stack is the same code with another project name, taken from a hash of the folder, and four free ports.
- DuckDB's extension files are kept in `.data/` in the project and not in the user's home, so that no other project shares or replaces them. The checksums are in `infra/duckdb/extensions.sha256`, for `windows_amd64` and `linux_amd64`. The Windows ones equal those of the spike.

**Debezium's offset mismatch strategy: left at its default.** Spec 0.4 asked whether it detects a recreated slot. Three cases were run on Debezium Server 3.8.0.Final, each with entries written while Debezium was stopped:

| Case | `no_validation` (default) | `trust_offset` |
| --- | --- | --- |
| Slot dropped and made again | Exits: "Last recorded offset is no longer available on the server" | Exits, same message |
| Slot dropped, not made again | Not run | Exits |
| Slot moved past the stored offset with `pg_replication_slot_advance` | Keeps running; 9 entries in Postgres, 0 in Kafka | Keeps running; 11 entries in Postgres, 0 in Kafka |

The documentation says `trust_offset` fails in the third case. It logged a warning ("Changes between these positions will not be streamed again") and streamed on. The setting would only suggest a protection that is not there. Debezium stops by itself in the first case, which is the one that can happen by accident, and `dev up` stops before it.

**Pins added in milestone 2**

| Component | Version | Where |
| --- | --- | --- |
| Base image of the writer | `ghcr.io/astral-sh/uv:0.13.1-python3.13-trixie-slim`, digest `sha256:7dd72af08bde` | `infra/bronze-writer/Dockerfile` |
| `actions/cache` | v6.1.0, commit `55cc8345863c` | `.github/workflows/ci.yaml` |

PyIceberg, PyArrow, DuckDB and confluent-kafka have the versions of ADR-0001.

**Memory and start time**

Debezium runs with `-Xms128m -Xmx384m`. Measured with `docker stats` on the owner's machine, on a stack of its own:

| Container | Idle, after `dev up` | After 5,676 entries | After one transaction with 200,000 lines | Spike, same transaction, no limit |
| --- | --- | --- | --- | --- |
| Debezium | 356 MiB | 411 MiB | 519 MiB | 798 MiB |
| Kafka | 194 MiB | 250 MiB | 304 MiB | 259 MiB |
| Silo | 67 MiB | 221 MiB | 312 MiB | 154 MiB |
| Bronze writer | 88 MiB | 126 MiB | 253 MiB | none |
| Source database | 44 MiB | 63 MiB | 144 MiB | 184 MiB |
| Catalog database | 95 MiB | 124 MiB | 137 MiB | 127 MiB |
| Lakekeeper | 34 MiB | 35 MiB | 37 MiB | 30 MiB |
| **Total** | **878 MiB** | **1,230 MiB** | **1,706 MiB** | **1,552 MiB** |

The heap limit holds for the largest transaction the spike used. The stack as a whole is a little larger than the spike's, because it now has the bronze writer. `dev up` took 22 to 24 seconds with all images present, 60 seconds the first time, when it also built the writer's image, and about 10 seconds on a running stack.

On a GitHub runner (`ubuntu-24.04`) the stack starts and all end-to-end and scenario tests pass in 2.5 minutes, image downloads included. `silo.localhost`, the Kafka volume's owner and `127.0.0.1`, the three things ADR-0001 was unsure about on Linux, work there unchanged.

## 4. Consequences

- The writer cannot run without Silo's container, and recreating Silo recreates the writer. It could not work without Silo anyway.
- The writer's image has a tag computed from the files it is built from, and `dev up` builds it only if that tag does not exist. The first version ran `up --build` every time. The verifier found that Docker Desktop gives an unchanged build a new id, so that every `dev up` replaced a healthy writer.
- `dev down` removes containers and volumes, not images. Each changed version of `lake/` or `source/` leaves an image behind; `docker image rm` is the way to clean them up.
- Two clones of this repository can run their tests at the same time. Two `dev up` stacks need different ports and project names in their `.env`.
- A lost slot means `dev down`: the source's rows are gone with it. That is acceptable for generated data only.
- Harder: a slot that is moved by hand while Debezium is stopped loses changes, and nothing in milestone 2 notices. S1 should block the run from milestone 3a on.
- Harder: other platforms than the two above have no checksum, so `init` refuses to run there until one is added.

## 5. How to break it

- Drop the slot after the first row and run `dev up`: `test_a_lost_slot_is_not_created_again_once_there_are_rows` in `tests/source/test_slot.py`.
- Give Debezium another slot name: `test_dev_up_does_not_start_debezium_without_its_slot` in `tests/integration/test_dev_up.py`, on the whole stack.
- Change one bit of an extension file: `tests/integration/test_duckdb_extensions.py`.
- Stop everything, write nothing down, and start again: `test_dev_up_continues_after_a_stop`.

## 6. Interview questions

1. **Why must the slot exist before the first row?** Postgres keeps changes for a slot only from the moment it is created. With the slot first, the change stream holds every row and no initial snapshot is needed.
2. **Why does `dev up` read the slot's name from Debezium's file?** Debezium creates a missing slot by itself, at the current position. A typing error in its configuration would lose every earlier row without an error.
3. **Why does the bronze writer share a network namespace with the object store?** The catalog hands one S3 address to every client, and it ends in `.localhost`. libcurl always takes such a name as loopback, so the container's loopback has to be Silo.
4. **How is an extension pinned that has no version?** By the checksum of its file, which is committed. A new build under the same address stops `init`.
5. **Why a restart limit?** A lost connection heals with a restart. An offset that no longer exists does not, and a container that restarts for ever looks healthy from a distance.
