# ADR-0002: the source is a schema and a seeder, modelled on `payment-ledger-recon`

Date: 2026-12-27. Status: accepted. The owner accepted option C of known issue 2 in the first spec review, and confirmed the cached balance, the setup order and the rest of this record after the second. `0001` is reserved for the spike and is written after this record.

## 1. Context

Spec 0.1 had Ledgerlake build its own ledger service in Python. The owner is building a deeper ledger in Java in `payment-ledger-recon`, with the same design. Two similar ledgers on one profile would put the weaker one in the project that is meant to show data-platform work, and the review's service findings (F10, F11) were all in that part.

## 2. Options

- **A. Keep the Python ledger service.** Ledgerlake stays self-contained for backend readers. Costs a full milestone, duplicates the other project, and needs fixes to replay and constraints that have nothing to do with the lakehouse.
- **B. A thin Python service as a fixture.** Smaller than A, still an API to build, explain and keep correct.
- **C. No service. A source schema plus a seeder that writes to Postgres directly.**
  - **C1. Run the other project's migrations unchanged.** No drift on day one, but the files need that project's roles, create tables Ledgerlake does not use, and tie Ledgerlake to a schema that is still being verified.
  - **C2. Ledgerlake owns an adapted, dated copy of the ledger tables.** A small, known set of differences, and no dependency on the other repository.

## 3. Decision

C2. Ledgerlake's source tables are `accounts`, `journal_entries` and `journal_lines` as defined in `V3__ledger.sql` of `payment-ledger-recon` at commit `e9be5fc`. The snapshot is in `docs/review/recon-schema/`.

Differences from the snapshot, and nothing else:

1. Role names are Ledgerlake's own.
2. A fourth role, `ledger_run`, is added for `ledgerlake run`. It can read the source tables, take the checkpoint's table locks and insert checkpoints.
3. The platform accounts are inserted in a separate step, after the publication and the replication slot exist, so that the change stream holds every row ever written.
4. A `source_checkpoints` table is added for the source-consistency checks.
5. The captured tables get `REPLICA IDENTITY FULL`.
6. Added in milestone 1: the balance check's function has a fixed `search_path` (ADR-0003). The snapshot does not have it.

The cached balance stays on `accounts`, as in the snapshot. Change capture therefore delivers an account update with every journal entry, and the lake checks the cached balance against the lines (checks I7 and S2).

## 4. Consequences

- Milestone 1 becomes "source schema and seeder". There is no API, no request idempotency and no outbox in this repository. The backend reader is served by the other repository, and the README says so.
- The seeder must follow the same write protocol as a real service (lock accounts in ascending id order, check the available balance, write the entry, its lines and the counters in one transaction), from several connections, or the interesting interleavings never happen.
- The two schemas can drift. Ledgerlake does not follow the other project; connecting the two later means comparing the schemas again.
- The journal tables reject `UPDATE`, `DELETE` and `TRUNCATE` for every role, so tests cannot reset them. Each test run needs a fresh database, and `dev down` removes the volume.
- Postgres 17 or later is required: `ledger_run` needs the `MAINTAIN` privilege for its locks. `UNIQUE NULLS NOT DISTINCT` alone would need 15.
- Harder: currency is enforced by a `CHECK`, which a superuser session with `session_replication_role = replica` cannot bypass. The malformed-row scenario therefore uses a line on an account that does not exist, which that setting does allow.

## 5. How to break it

The database does not check that an account's cached balance equals its lines: a balanced entry inserted by raw SQL without the counter updates commits. This design makes that visible in the lake instead of hiding it.

- Milestone 1: direct-SQL tests show the database rejects an unbalanced entry, an entry with one line, and an update or delete of a journal row, and show that it accepts the entry with the missing counter update.
- Milestone 3b: check I7 fails the run on exactly that entry and names its source transaction, so that `resolve` can clear it. S2 fails on it too.

## 6. Interview questions

1. **Why is there no service in front of the source database?** The project shows change capture and a gated lakehouse. A service would be a second, weaker copy of the companion project's core and would add nothing the lake needs.
2. **Why a copy of the schema and not the other project's migrations?** Those need that project's roles and unrelated tables, and its schema was still under verification. A dated copy with five listed differences can be explained and does not move.
3. **What does the lake catch that the source database cannot?** A cached balance that disagrees with the journal lines. The database enforces balanced entries and append-only rows, but nothing ties the counter to the lines.
4. **Why does the seeder write from several connections?** One connection produces transactions in a neat sequence. Interleaved transactions are what test assembly by source transaction, commit order and the checkpoint.
5. **What happens when the other project changes its schema?** Nothing here. The source-schema check (C5) would block a run on an unexpected change only if the two were connected, which is out of scope for the MVP.
