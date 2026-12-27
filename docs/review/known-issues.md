# Known issues going into the spec review

These were found after the spec was drafted and are not yet reflected in `SPEC.md`. The spec reviewer gives a recommendation on each. The owner decides.

**Status, 2026-12-27:** all four are decided and applied in spec 0.2. Issue 1: option A, with no `Makefile`. Issue 2: option C (ADR-0002). Issues 3 and 4: see `docs/checkins/M0-spec-review.md`. The decisions are recorded in `docs/checkins/M0-spec-review-answers.md`. The text below is kept as it was written.

## 1. The spec assumes `make`; the owner's machine is Windows

`SPEC.md` uses `make up`, `make demo` and `make lint test`, and lists a `Makefile` in the repo layout. The owner works on Windows 11 in PowerShell, where `make` is not installed by default. CI is Linux.

Options:

- **A. Python entry point.** Every developer command becomes a subcommand of the existing CLI, run as `uv run ledgerlake dev up`, `... dev demo`, `... dev test`, `... dev lint`. Works the same in PowerShell and on Linux. A `Makefile` may wrap these for people who have `make`.
- **B. `just`.** A `justfile` replaces the `Makefile`. One extra tool to install on every machine.
- **C. Keep `make`** and document how to install it on Windows.

Recommendation going in: A. The README's quickstart must be commands that work on a clean Windows machine with Docker Desktop and `uv`.

## 2. Overlap with the owner's other project, `payment-ledger-recon`

The owner is building a second portfolio project in parallel, in a separate folder that agents in this repository cannot read. Summary of it:

- **Stack:** Java 21, Spring Boot, PostgreSQL, Flyway, Resilience4j; a React dashboard.
- **Scope:** a merchant payments API (authorize, capture, void, refund, payout) that posts to a double-entry ledger; an independent processor simulator; settlement file ingestion; a reconciliation engine that matches the ledger against the simulator's settlement files and classifies breaks.
- **Its ledger:** `accounts`, `journal_entries`, `journal_lines` with a debit or credit side and positive amounts; append-only journal enforced in the database; cached balance per account; `SELECT ... FOR UPDATE` in ascending account id order; deferred constraint trigger for balanced entries; API idempotency keys with replay.
- **Explicitly out of its scope:** Kafka or any message broker, a transactional outbox, fraud rules, currency conversion.

Where the two projects overlap:

| Area in Ledgerlake | Overlap | Note |
| --- | --- | --- |
| Ledger domain model, transfer write path | High | Same design, simpler, in Python instead of Java |
| Ledger service API, idempotency | High | The other project goes much deeper (leases, unknown outcomes, recovery) |
| Milestone 1 (ledger service) | High | Builds a weaker copy of the other project's core |
| CDC, bronze, exactly-once landing | None | |
| Iceberg, write-audit-publish, quarantine, time travel | None | |
| Checks R1 and R2 ("reconciliation") | Name only | Here it means a replica agrees with its source. There it means two independent systems agree on money |
| Transactional outbox | None | The other project excludes it |

Options:

- **A. Keep the spec as written.** Ledgerlake builds its own Python ledger service. Cost: two similar ledgers on one GitHub profile, the weaker one in the project meant to show data-platform skill, and one more milestone to build and study.
- **B. Thin fixture.** Keep a Python source, but cut it to the minimum that produces realistic changes: accounts, transfers, idempotent writes. Drop reversals, overdraft limits and the service-level property tests. The README calls it a source fixture. Milestone 1 shrinks.
- **C. Shared ledger model.** Ledgerlake's source tables adopt the other project's ledger data model (`accounts`, `journal_entries`, `journal_lines`). A small Python seeder writes valid and deliberately faulty data straight to Postgres. There is no FastAPI service and no outbox in the MVP. Ledgerlake still runs standalone with one command. A later, optional compose profile captures from the real Java core's database, so the two repositories form one system: the payments core, and the lakehouse that ingests and audits it.

Under C, the spec changes as follows: the "Ledger domain model" and "Ledger service API" sections are replaced by a source contract and a seeder; milestone 1 becomes "source schema and seeder"; scenario 1 (client retry) is dropped; invariants I1 to I6 are restated against the journal model (balanced entries, at least two lines, positive amounts, cached balance equals computed balance, trial balance); the "backend interviewer" reader is served by the other repository.

Under any option, rename checks R1 to R4 from "reconciliation" to "source consistency" so the two projects do not use one word for two things.

Recommendation going in: C. The owner has not decided.

## 3. Not yet specified

- The verifier agent's definition and what evidence it must produce per milestone.
- The check-in note template for `docs/checkins/M<n>.md`.
- Which tasks inside each milestone may run in parallel.

The reviewer proposes all three.

## 4. Status of the tooling claims in the spec

The claims in the Architecture table and under "Open questions for the spike" were checked against vendor documentation on 2026-12-27. None has been run. Treat each as unverified until the reviewer re-checks it and the spike exercises it.
