# ADR-0003: how the source schema is applied, how tests get a database, and the tool pins of milestone 1

Date: 2026-12-28. Status: accepted for milestone 1; the owner reviews it with the M1 check-in.

## 1. Context

The spec says the source schema is plain SQL files, that four roles exist, and that every test which writes to the source needs a fresh database, because the journal tables cannot be emptied. It does not say how the files are split, who runs each one, where passwords come from, or how a test gets its database. Milestone 1 also adds the first development tools and the first CI workflow, and every version must be pinned.

## 2. Options

**How the schema is split and applied**

- **A. One file, as in the spike.** Short, but one file cannot be run by one role: roles need a superuser, tables need the owner, and the platform accounts must wait for the replication slot.
- **B. A migration tool.** Rejected by ADR-0002 and by the stack rules: no Alembic, and nothing here is ever migrated in place.
- **C. Numbered SQL files, one per role and step, applied by a small Python module.**

**Where role passwords come from**

- **A. In the SQL file.** A secret in the repository.
- **B. `CREATE ROLE ... PASSWORD` built in Python.** Works, but then the role definitions are not in SQL.
- **C. Roles created in SQL without a password; Python sets the passwords from its settings.**

**How a test gets a fresh database**

- **A. One container per test.** Fully isolated, about three seconds per test.
- **B. One container per session and a transaction rolled back per test.** Fast, but the rules under test fire at COMMIT, and the seeder commits.
- **C. One container per session and a new database per test,** with the schema applied by the same code `dev up` will use.

## 3. Decision

**Schema: C.** The files are in `source/schema/` and `source/schema/setup.py` applies them:

| File | Runs as | Holds |
| --- | --- | --- |
| `001_roles.sql` | superuser, once per cluster | The four roles |
| `002_database_grants.sql` | superuser, once per database | `CREATE` on the database for the owner, schema rights |
| `003_ledger.sql` | `ledger_owner` | The copy of `V3__ledger.sql`: tables, constraints, triggers |
| `004_ledgerlake.sql` | `ledger_owner` | `source_checkpoints`, `REPLICA IDENTITY FULL`, the grants |
| `005_publication.sql` | `ledger_owner` | The publication of the four captured tables |
| `006_platform_accounts.sql` | `ledger_app` | The twelve platform accounts |

Each setup function skips a step whose result exists. `003` and `004` run in one transaction.

Three differences from `spike/sql/schema.sql`, none of which changes a table:

- `ledger_check_entry_is_balanced()` has `SET search_path = public, pg_temp`. The function names its tables without a schema, and Postgres looks in the session's temporary schema first. Any role may create temporary tables, so a session could put a balanced copy of an entry's lines in a temporary `journal_lines` and commit an unbalanced entry behind it. The verifier found this and showed it as `ledger_app`. The snapshot of `payment-ledger-recon` has the same gap; that project is not followed, and the owner may want to carry the fix over.
- `ledger_app` gets no grant on sequences. The ids are identity columns, and an insert into one needs no sequence privilege; the tests insert as `ledger_app` without it.
- The publication is its own file, because the spec makes it its own setup step.

Comments that referred to the other project's service and ADRs were rewritten for this repository.

**Passwords: C.** `ALTER ROLE ... PASSWORD` takes no bound parameter, so the value is quoted on the client with `psycopg.sql.Literal`.

**Test databases: C.** The helper is `tests/support.py`. The container is `postgres:18.7` with `wal_level=logical`, published on `127.0.0.1` on a port Docker picks. A database with the schema costs about 0.1 s.

**Pins added in milestone 1**

| Tool | Version | Where |
| --- | --- | --- |
| ruff | 0.17.8 | `pyproject.toml`, dev group |
| mypy | 2.5.0 | same |
| pytest | 9.2.0 | same |
| Hypothesis | 6.179.0 | same |
| testcontainers | 4.16.0 | same |
| hatchling | 1.33.0 | `pyproject.toml`, build backend |
| `actions/checkout` | v7.0.1, commit `3d3c42e5aac5` | `.github/workflows/ci.yaml` |
| `astral-sh/setup-uv` | v10.4.2, commit `36300bab3f61` | same |
| GitHub runner | `ubuntu-24.04` | same |

These are the newest releases on 2026-12-28, as resolved by `uv add` and read from each action's releases. All 29 resolved Python packages are locked in `uv.lock`, and CI installs with `uv sync --locked`. psycopg stays at 3.3.11 from ADR-0001. The spike's other packages (PyIceberg, PyArrow, DuckDB, confluent-kafka) are added in milestone 2, when code first imports them.

The CLI uses `argparse` from the standard library. The developer commands run each tool as `python -m <tool>` with the project's interpreter, so they behave the same in PowerShell and on Linux.

## 4. Consequences

- `dev up` in milestone 2 calls the four setup functions and adds the slot between the publication and the platform accounts. Nothing about the schema has to change for it.
- A test never sees another test's rows, and nothing needs to be cleaned up. The cost is one `CREATE DATABASE` and one schema run per test.
- The roles belong to the cluster, not to a database, so all test databases share them. A test that changed a role would affect the others; none does.
- Harder: the SQL files are sent as one simple query each. A syntax error is reported with a position in the file, but not with a statement number.
- Harder: `spike/` is excluded from ruff and mypy. It is deleted in milestone 2.
- The library testcontainers publishes ports on every interface through its own methods. The helper sets the port binding directly to keep it on loopback; a library update could break that line, and a test run would show it at once.

## 5. How to break it

- A role that should not be able to change the journal can: `tests/source/test_schema_rejects.py` runs every change as `ledger_app`, as the owner and as a superuser.
- A setup step that fails when run twice: `test_every_setup_step_can_run_a_second_time`.
- A grant that is missing or too wide: `tests/source/test_privileges.py`, including the column count `ledger_run` sees in `information_schema`.
- A temporary table that shadows a journal table: `tests/verification/test_m1_balance_check_bypass.py`, written by the verifier. It failed for all three roles before the fix.
- A floating-point type in the schema or `float` in the code: `tests/unit/test_no_float.py`.

## 6. Interview questions

1. **Why does every test get its own database?** The journal rejects update, delete and truncate for every role, so a test cannot clean up. A rolled-back transaction would not do either: the balance rule is checked at commit.
2. **Why are the roles created without passwords?** So the SQL files hold no secret. A role without a password cannot log in over the network; the setup code sets the password from its settings.
3. **Why does the append-only rule need both a missing grant and a trigger?** The grant stops the seeder's role. The trigger stops the roles that have the privilege anyway: the owner and a superuser.
4. **How can an unbalanced entry exist for a moment inside a transaction?** The check is a deferred constraint trigger. An entry is written as a header and then its lines, so it is checked once, at commit.
5. **Why is `MAINTAIN` granted to the run's role?** It allows `LOCK TABLE ... IN SHARE MODE` without granting update, delete or truncate. That is the reason for Postgres 17 or later.
