# M0: the owner's answers to the check-in

Date: 2026-12-27. The check-in is `M0.md`. The owner accepted all five suggested answers of its section 8.

| # | Question | Answer | Done |
| --- | --- | --- | --- |
| 1 | Apply the spike's results to the spec as version 0.4 | Yes | Applied in its own commit. See below |
| 2 | How to pin the DuckDB Iceberg extension | Checksums per platform in the repository, verified after install; no binaries in git; CI caches the files | In spec 0.4; built in milestone 2 |
| 3 | Remove the two leftover anonymous volumes | Yes, after they have been looked at | See "The two volumes" below |
| 4 | What happens to `spike/` | Keep it until milestone 2's end-to-end test covers the same ground, then delete it in its own commit | In spec 0.4 as a milestone 2 criterion |
| 5 | Other containers that stopped during the verifier's first pass | Most likely that project's own test runs | Nothing to do here |

## What spec 0.4 changed

- "Open questions for the spike" became "Spike results": the ten answers in one table, with ADR-0001 as the record.
- Python 3.13 and Postgres 18.7 are named.
- Three rules for addresses and ports: published on `127.0.0.1` only; host clients use `127.0.0.1`; the S3 address is `http://silo.localhost:<port>`, with the same port inside and outside the Silo container.
- `dev up` step 1 has the one-shot container for the Kafka volume. Step 7 refuses to start Debezium unless the configured slot exists.
- The DuckDB extensions are pinned by checksum, verified by `ledgerlake init`, with automatic install and load switched off.
- The audit reads branches through a PyIceberg scan, as before; the spec now says why, given that DuckDB could read them too.
- Milestone 2 has five more criteria: the slot refusal, the checksum check, a heap limit for Debezium with a new memory measurement, the first run of the stack on Linux in CI, and deleting `spike/`.

One thing in spec 0.4 goes beyond the list in the check-in, and is recorded here so it is not silent: the "Spike results" section says that a slot lost while the pipeline runs is not guarded in milestone 2, and that check S1 should block the run from milestone 3a on. That is an expectation from the design, not something the spike showed. No acceptance criterion was added for it.

## The two volumes

Both were looked at, read-only, before anything was removed:

- No container, running or stopped, used either of them.
- Each held a copy of the `/debezium/config` directory of the Debezium Server 3.8.0.Final image, file for file, plus an empty `application.properties`, which is the mount point that the spike's compose file adds. The image declares that directory as a volume, so every Debezium container gets one.
- Their creation times, 22:05 and 22:28 UTC on 2026-12-27, fall in the verifier's first pass.

They were therefore the spike's own, left behind when the verifier removed Debezium containers by hand, and they held no data of anyone's. Both were removed with `docker volume rm`. Fifteen other unused anonymous volumes on the machine belong to other projects and were not touched.

`docker compose --profile capture down -v` removes these volumes together with the containers; only a container removed by hand leaves one behind.

