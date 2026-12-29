# 13: the stack, the tests and CI

## In short

One command starts seven long-running containers on one machine, in an order that cannot lose data. The tests run in five layers, from pure functions to the whole stack, and crash tests stop the process at named points and not by chance.

## What it does

| Command | Does |
| --- | --- |
| `dev up`, `dev down` | Start and set up the stack; remove it with all its data |
| `dev demo` | `dev up`, then the five failure scenarios, each one checked (`lake/demo.py`, [ADR-0015](../adr/0015-the-demo-and-looking-at-the-lake.md)) |
| `dev seed`, `dev fault` | Write traffic, or something broken |
| `init`, `run`, `resolve`, `query` | The lake's own steps |
| `dev lint`, `dev test` | The checks that CI runs too |

All of them are in [cli.py](../../lake/cli.py) and start with `uv run ledgerlake`. There is no `Makefile`, because the same line has to work in PowerShell and on Linux.

## How it works

**The containers,** from [compose.yaml](../../compose.yaml): the source Postgres, Kafka, Silo, a second Postgres for the catalog, Lakekeeper, Debezium and the bronze writer. Two more run once and end: one hands Kafka's volume to the right user, one sets up Lakekeeper's database.

**The order of `dev up`** is the list in `up` in [stack.py](../../lake/stack.py):

1. start Postgres, Kafka, Silo and Lakekeeper;
2. create the roles and the source schema;
3. create the publication and the replication slot;
4. create the topics;
5. run `ledgerlake init`;
6. insert the platform accounts;
7. start Debezium and the bronze writer.

The slot comes before the first row, and Debezium starts only after its slot was seen. Both rules prevent the same failure: rows in Postgres that never reach the lake, without any error ([03](03-change-capture.md)). Each step skips what exists already, so `dev up` can be run again after a stop.

**The writer's image** gets a tag that is a checksum of the files it is built from (`writer_tag`). It is built only if that tag does not exist, so an unchanged writer keeps running.

**The test layers:**

| Layer | Folder | Needs |
| --- | --- | --- |
| Unit | [tests/unit/](../../tests/unit/) | Nothing |
| Property | [tests/property/](../../tests/property/) | Postgres for the traffic test |
| Source integration | [tests/source/](../../tests/source/) | Postgres in a container |
| End to end | [tests/integration/](../../tests/integration/) | The whole stack |
| Scenario | [tests/scenarios/](../../tests/scenarios/) | The whole stack |

A sixth folder, [tests/verification/](../../tests/verification/), has tests by a separate verifier agent. The builder does not edit them.

**Crash points.** `crash_point` in [crashpoints.py](../../lake/crashpoints.py) does nothing, unless the variable `LEDGERLAKE_CRASH_POINT` names the place. Then the process ends at once, without any cleanup, as after a kill.

**Stacks for tests.** The tests never use your own stack. `running_stack` in [compose_stack.py](../../tests/compose_stack.py) starts one with another project name and free ports. There are two, defined in [conftest.py](../../tests/conftest.py). Quarantine cannot be undone, and most tests compare silver with Postgres row for row. So tests that quarantine something on the real pipeline use a second one, `fault_stack`.

**CI.** [ci.yaml](../../.github/workflows/ci.yaml) has three jobs: lint and types, the fast tests, and all tests that need the stack.

## Why it is built this way

- **A real Postgres and not SQLite or a mock.** Locks, deferred triggers and roles are what is tested. A substitute would test itself.
- **A new database for every test that writes to the source.** The journal cannot be emptied. A rolled-back transaction would not do, because the balance rule fires at commit ([ADR-0003](../adr/0003-source-setup-test-databases-and-tool-pins.md)).
- **Crash points and not a kill after some seconds.** A timed kill hits another line each time.
- **Pinned versions everywhere.** Images by version tag, Python packages by lock file, actions by commit. A new release cannot change a result overnight.
- **Ports on `127.0.0.1` only.** The passwords are local ones and the catalog has no authentication ([ADR-0005](../adr/0005-the-stack-and-dev-up.md)).

## What breaks without it

| Without | What happens | Test |
| --- | --- | --- |
| Steps that skip what exists | A second `dev up` fails or replaces something | `test_a_second_dev_up_leaves_a_running_stack_alone` |
| The slot before the first row | The first accounts are missing in the lake | `test_no_first_row_is_written_without_the_slot` |
| Marking tests by what they use | A test runs in no CI job, and CI stays green | `test_every_test_runs_in_exactly_one_ci_job` |
| Pinned images | The stack changes by itself | `test_every_image_is_pinned_to_a_version` |
| A heap limit for Debezium | It may take a quarter of the machine's memory | `test_debeziums_jvm_runs_with_a_heap_limit` |

## Questions an interviewer may ask

1. **How do you test "exactly once"?** With a process that dies between the Iceberg commit and the next read from Kafka. After a restart, every offset is there once, with no gap. Without the offsets in the commit, that test fails.
2. **What does a property test add?** It looks for cases that nobody thought of. The assembly test tries a thousand random deliveries and found an assumption that nobody had written down ([07](07-assembly.md)).
3. **How do you test concurrency without flaky tests?** The test waits for a state that the server reports, such as "this session is waiting for a lock", and fails if it never comes. No test sleeps and hopes.
4. **Why is a loop with a short sleep allowed there?** It does not decide the result. It only asks again whether the state has come. The sleep could be any length, and the test would mean the same.
5. **Why does the bronze writer restart at most five times?** A lost connection heals with a restart. An offset that no longer exists does not, and a container that restarts for ever looks healthy from a distance.
6. **Is this a production setup?** No. It has one broker, one machine and local passwords. The design ideas carry over, and the operation does not.

## Look for yourself

The fast tests need Docker for one Postgres container. The full run starts two stacks and takes much longer:

```powershell
uv run ledgerlake dev test --fast
uv run ledgerlake dev test
```

What is running, the two containers for Debezium and the writer included:

```powershell
docker compose --profile capture ps
```
