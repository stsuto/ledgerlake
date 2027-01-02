# Ledgerlake: standing rules for every agent

Read this file first, then `SPEC.md`. The spec is the source of truth. If the spec and the code disagree, the spec wins until the owner changes it.

## What this is

A small payments ledger whose every change is captured with CDC into an Iceberg lakehouse. No batch reaches the published tables until it passes contract, ledger-math and source-consistency checks. Everything runs on one machine with no cloud account.

It is a portfolio and learning project. Two consequences:

1. **Correctness under failure is the product.** Duplicate delivery, crashes between commits, bad batches and schema changes are the features. Happy-path plumbing is secondary.
2. **The owner did not write this code and must be able to explain all of it in an interview.** Write code one person can read in a sitting: small modules, explicit SQL, no clever abstractions, no framework magic hiding the important step.

## Current state

Milestones 0 to 4 are done and checked in, and with them the MVP. Milestone 5a is done and checked in too. The check-ins are `docs/checkins/M0.md`, `M1.md`, `M2.md`, `M3a.md`, `M3b.md`, `M4.md` and `M5.md` (which is that of 5a), with the owner's answers in the `-answers.md` file next to each. `SPEC.md` is at version 0.14. ADR-0001 holds the pinned versions and what the spike found, ADR-0003 the development tools and the schema setup, ADR-0004 the seeder, ADR-0005 the stack and `dev up`, ADR-0006 the bronze writer, ADR-0007 the assembly of source transactions, ADR-0008 the run, ADR-0009 the checkpoint and the comparison with the source, ADR-0010 the lock and the recovery, ADR-0011 the row contracts and C4, ADR-0012 the audit gate and the quarantined set, ADR-0013 the incident report, ADR-0014 quarantine and `resolve`, ADR-0015 the demo and `ledgerlake query`, ADR-0016 two source transactions with one id, ADR-0017 late lines, a changed type and a deleted line.

What exists: the source schema and the seeder in `source/`; the compose stack with `dev up`, `dev seed`, `dev fault` and `dev down` in `lake/stack.py`; `ledgerlake init` in `lake/setup.py`; the bronze writer in `lake/bronze/`; `ledgerlake run` in `lake/applier/`, with its lock, checkpoint, recovery, row contracts and quarantine; `ledgerlake resolve` in `lake/applier/resolve.py`, which writes only with `--yes`; `ledgerlake query` in `lake/query.py`, which cannot write; `dev demo` with scenarios 1 to 5 in `lake/demo.py`; scenarios 6, 8 and 9 as tests in `tests/scenarios/`; the README with its GIF, drawn by `docs/demo/record.py`; the study notes in `docs/learning/`; all fifteen checks and the incident report, C1 to C3 in `lake/applier/`, the rest in `lake/audit/`; and CI on GitHub (`stsuto/ledgerlake`, public) with three jobs, one of which starts the whole stack. The spike is deleted and is in the history.

Not there yet, all of it in 5b: `ledgerlake migrate` with the new-column fault and scenario 7, `ledgerlake status`, and the demo of all nine scenarios. Snapshot expiry and compaction are out of scope (`SPEC.md`, "Out of scope for the MVP").

The next task is milestone 5b. The owner has accepted the check-in of 5a (`docs/checkins/M5-answers.md`), and the handoff is `docs/checkins/M5b-handoff.md`. It starts when the owner asks for it, in a new session. Until then, write no project code and start no containers other than the ones the tests start.

## Stack (decided in SPEC.md; do not substitute)

- Python 3.13 for every component we write. `uv`, ruff, mypy strict, pytest, Hypothesis, testcontainers.
- Postgres 18.7 as the source database (the design needs 17 or later). Its schema is plain SQL files; the seeder uses explicit SQL through `psycopg`. Pydantic 2 for the row contracts.
- There is no ledger service: no FastAPI, SQLAlchemy or Alembic (ADR-0002).
- Debezium Server for change capture, Apache Kafka (`apache/kafka-native`) as the event log, Silo for object storage, Lakekeeper as the Iceberg REST catalog.
- PyIceberg for every write to Iceberg; DuckDB for checks and queries.
- Docker Compose for local runs, GitHub Actions for CI.

Rules for the stack:

- Open-source components only. Nothing that needs a license key or a trial. This rules out Redpanda, which is no longer open source, and Redpanda Connect's enterprise connectors.
- No Spark, no Flink. Debezium is the only JVM process.
- Do not rely on remembered version numbers or API details. Look up the current official docs and pin exact versions. The pins are in ADR-0001; a changed pin is recorded there. Never use the `latest` tag.

## Hard rules

Money and data:

- Amounts are integers in minor units plus an ISO 4217 currency. `float` never touches money.
- Journal entries and lines are append-only in the source. Corrections are new reversing entries.
- Bronze is append-only and is never rewritten. Only the bronze writer appends to it; test faults are injected upstream, in Postgres or Kafka.
- A silver table's `main` changes only through the publish step of a run that passed the gate. The only other writes to `main` are `ledgerlake init` (one empty snapshot) and `ledgerlake migrate` (an additive schema change); neither changes a published row.
- These two rules are about the real tables. A test may write directly to the bronze and silver tables of a lake it created for itself (`LakeNames` with a suffix), broken rows included.
- No card numbers or real personal data anywhere: not in code, tests, fixtures, logs or docs.

Tests:

- Never delete, disable, skip or weaken a test to get green. A flaky test is a bug: find the cause.
- Database tests run against real Postgres in testcontainers. No SQLite, no mocked repositories for ledger logic.
- Never "fix" a race with a sleep or a retry-until-green loop. Waiting for a state that the server reports (a session blocked on a lock, as in `tests/source/concurrency.py`) is allowed, if a timeout fails the test when the state never comes.
- A claim in the README needs a test that fails without the behavior. "Exactly once" needs the test that kills the writer between the Iceberg commit and the next poll.

Honesty:

- Report failures and shortcuts in the check-in notes. A truthful "not done" beats a false "done".
- Never claim PCI DSS or ISO 20022 conformance. This is not a payment processor.
- No secrets in the repository. Commit a `.env.example` only.

## Environment

- The owner's machine is Windows 11, x64, with Docker Desktop. Every developer command must work from PowerShell and on Linux CI: they are all `uv run ledgerlake dev ...`, and there is no `Makefile`.
- Keep shell scripts and anything mounted into a container LF (`.gitattributes` is already set up).
- Everything runs locally. Do not create cloud resources.
- Ports are published on `127.0.0.1` only, and host clients connect to `127.0.0.1`, not `localhost`: on Windows that name resolves to IPv6 first. The S3 address is `http://silo.localhost:<port>` for every client (ADR-0001).
- Other projects' containers run on this machine. Never stop, remove or restart a container, volume or network that this project did not create.

## Workflow

- Milestones run in order: 0, 1, 2, 3a, 3b, 4, 5a, 5b. Inside a milestone, independent tasks may run in parallel in separate git worktrees and merge to `main` only when green.
- A separate verifier agent checks each milestone against its acceptance criteria and writes no feature code. Its definition is `.claude/agents/verifier.md`. The builder never edits the tests it writes in `tests/verification/`; the main session commits them unchanged, in a commit of their own.
- Git: `main` is always green. Small commits with conventional messages. Do not squash or rewrite history: the owner will read it. Never force-push.

Check-ins (stop conditions):

- At the end of each milestone, write `docs/checkins/M<n>.md` from `docs/checkins/TEMPLATE.md` and **stop until the owner replies**.
- Also stop and ask when an acceptance criterion cannot be met as written, the spec contradicts itself, a required tool is missing on the machine, or a decision would change the data model or a public contract in a way the spec does not cover.
- Do not stop for anything else. Make the reasonable choice, record it in an ADR, and continue.

## Decision records

Every non-trivial decision gets `docs/adr/NNNN-short-title.md`. The format is in `docs/adr/README.md`.

## Definition of done (every task)

- The milestone's acceptance criteria in `SPEC.md` are met and shown by tests that fail without the change.
- Lint, type check and the full test suite pass from a clean checkout.
- No TODO without an entry in the check-in note.
- A behavior change is in `SPEC.md` first, then in code.
- Code is commented where a step exists for a failure or concurrency reason: say which failure it prevents.
