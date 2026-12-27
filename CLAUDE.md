# Ledgerlake: standing rules for every agent

Read this file first, then `SPEC.md`. The spec is the source of truth. If the spec and the code disagree, the spec wins until the owner changes it.

## What this is

A small payments ledger whose every change is captured with CDC into an Iceberg lakehouse. No batch reaches the published tables until it passes contract, ledger-math and reconciliation checks. Everything runs on one machine with no cloud account.

It is a portfolio and learning project. Two consequences:

1. **Correctness under failure is the product.** Duplicate delivery, crashes between commits, bad batches and schema changes are the features. Happy-path plumbing is secondary.
2. **The owner did not write this code and must be able to explain all of it in an interview.** Write code one person can read in a sitting: small modules, explicit SQL, no clever abstractions, no framework magic hiding the important step.

## Current state

There is no code yet. The first task is the spec review (see `KICKOFF.md`, prompt 1). The reviewer's definition is in `docs/review/agents/spec-reviewer.md` and is installed into `.claude/agents/` as the first step of that task.

Until the owner has answered the review in `docs/checkins/M0-spec-review.md`:

- write no project code and scaffold nothing,
- do not edit `SPEC.md`,
- do not start containers other than to check that Docker works.

## Stack (decided in SPEC.md; do not substitute)

- Python for every component we write. `uv`, ruff, mypy strict, pytest, Hypothesis, testcontainers.
- FastAPI, SQLAlchemy 2, Alembic, Pydantic 2 for the ledger service; Postgres as its database.
- Debezium for change capture, Redpanda as the event log, MinIO for object storage, Lakekeeper as the Iceberg REST catalog.
- PyIceberg for every write to Iceberg; DuckDB for checks and queries.
- Docker Compose for local runs, GitHub Actions for CI.

Rules for the stack:

- Open-source components only. Nothing that needs a license key or a trial. This rules out Redpanda Connect's enterprise connectors and Redpanda's in-broker Iceberg Topics.
- No Spark, no Flink. Debezium is the only JVM process.
- Do not rely on remembered version numbers or API details. Look up the current official docs, pin exact versions, and record them in ADR-0001. Never use the `latest` tag.

## Hard rules

Money and data:

- Amounts are integers in minor units plus an ISO 4217 currency. `float` never touches money.
- Postings are append-only in the source. Corrections are new reversing transactions.
- Bronze is append-only and is never rewritten.
- A silver table's `main` changes only through the publish step of a run that passed the gate. No other code path writes to `main`.
- No card numbers or real personal data anywhere: not in code, tests, fixtures, logs or docs.

Tests:

- Never delete, disable, skip or weaken a test to get green. A flaky test is a bug: find the cause.
- Database tests run against real Postgres in testcontainers. No SQLite, no mocked repositories for ledger logic.
- Never "fix" a race with a sleep or a retry-until-green loop.
- A claim in the README needs a test that fails without the behavior. "Exactly once" needs the test that kills the writer between the Iceberg commit and the next poll.

Honesty:

- Report failures and shortcuts in the check-in notes. A truthful "not done" beats a false "done".
- Never claim PCI DSS or ISO 20022 conformance. This is not a payment processor.
- No secrets in the repository. Commit a `.env.example` only.

## Environment

- The owner's machine is Windows 11, x64, with Docker Desktop. Every developer command must work from PowerShell and on Linux CI. See `docs/review/known-issues.md`, issue 1, about `make`.
- Keep shell scripts and anything mounted into a container LF (`.gitattributes` is already set up).
- Everything runs locally. Do not create cloud resources.

## Workflow

- Milestones run in order. Inside a milestone, independent tasks may run in parallel in separate git worktrees and merge to `main` only when green.
- A separate verifier agent checks each milestone against its acceptance criteria and writes no feature code. Its definition is agreed in the spec review, before milestone 1.
- Git: initialise the repository as the first step after the spec review is accepted. `main` is always green. Small commits with conventional messages. Do not squash or rewrite history: the owner will read it. Never force-push.

Check-ins (stop conditions):

- At the end of each milestone, write `docs/checkins/M<n>.md` and **stop until the owner replies**.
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
