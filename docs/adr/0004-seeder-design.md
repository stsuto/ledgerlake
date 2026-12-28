# ADR-0004: the seeder: a plan from a seed, one thread per connection, and three faults

Date: 2026-12-28. Status: accepted for milestone 1; the owner reviews it with the M1 check-in.

## 1. Context

The spec fixes the seeder's write protocol, its four entry types and its three faults. It leaves open how several connections are driven, what "takes a random seed, so a run of traffic can be repeated" means when connections interleave freely, which accounts a reversal may name, and how tests can prove a concurrency rule without depending on timing.

## 2. Options

**Driving several connections**

- **A. `asyncio` with psycopg's async connections.** One thread, but every function becomes `async` and the write protocol is harder to read.
- **B. One thread per connection, with ordinary blocking code.** The protocol reads top to bottom.

**What the seed fixes**

- **A. Each connection draws from the random generator as it goes.** A reversal would have to pick from what the database holds at that moment, so the plan itself would depend on timing.
- **B. The whole plan is made first, as a pure function of the seed.** What the database makes of it still varies between runs.

**Proving the lock rules in tests**

- **A. Stress only: many connections, many operations.** Fails when the code is wrong often, not always.
- **B. Fixed interleavings.** Hold one writer mid-transaction, start the second, wait until Postgres reports it blocked, then continue.
- **C. Both.**

## 3. Decision

**B, B and C.**

- `source/seeder/posting.py` is the write protocol: `write_entry` is steps 1 to 5 and `post_entry` adds the commit or the rollback. The split exists so that a test can stop a writer before its commit.
- `source/seeder/traffic.py` makes the plan and runs each connection's list in its own thread. Entry ids come from the seeded generator, so the same seed gives the same ids and business keys. Running a plan twice posts nothing twice.
- An operation ends in one of four outcomes: posted, duplicate, insufficient funds, or target missing (a reversal whose entry is not in the journal, usually because it was skipped). Only a posted entry writes anything.
- A reversal names any earlier planned entry that is not itself a reversal, on any connection. Two reversals may name the same entry; they meet on the business key `reversal:<entry id>`.
- The capture fee is 2.9 %, rounded down, at least one minor unit (`source/seeder/money.py`). The spec gives no rate; any integer rule would do.
- `created_at` is the wall clock at the time of writing. It is not part of what the seed fixes.

**Faults** (`source/seeder/faults.py`):

- Each fault takes the connection it needs: a superuser's for the two that need `session_replication_role = replica`, `ledger_app`'s for the missing counter updates.
- The replica setting is `SET LOCAL`, so it ends with the fault's transaction.
- `open_fault_merchant` opens a new merchant account and funds it with one ordinary capture. That capture touches platform accounts, correctly; the fault itself never does.
- A fault updates its counters in ascending account id order, like the seeder locks its accounts. The first version updated them in line order, and the verifier made two faults deadlock each other.
- A fault's business key starts with `fault:`, and `reversal()` refuses such an entry. The plan cannot name one anyway.
- A fault's entry type is `CAPTURE`. The lake's contract will accept only the four known types, so an invented type would be quarantined by C1 before the check the fault is meant for.

**Tests.** The fixed interleavings are in `tests/source/test_seeder_concurrency.py`. They wait for `wait_event_type = 'Lock'` in `pg_stat_activity`, in `tests/source/concurrency.py`. That is a loop with a short sleep, and CLAUDE.md forbids fixing a race with one. This loop does something else: it waits for a state the server reports, and it fails with a timeout if the state never comes. Postgres's own isolation tester sequences its sessions the same way. The owner is asked about it in the M1 check-in.

## 4. Consequences

- The same seed gives the same plan, not the same journal. A payout that is posted in one run can be refused in the next. Tests assert rules that hold for every interleaving, never exact counts.
- Threads share nothing but the database: each has its own connection and its own cache of merchant account ids.
- An error on one connection, a deadlock included, is raised by `run_traffic` after the other connections finish.
- Harder: a failing property example cannot be replayed exactly, because the interleaving is not part of the example. The ledger queries in `tests/ledger_checks.py` name the offending rows instead.
- Harder: the balance check comes before the key check, as the spec orders them. A repeated payout can therefore be reported as insufficient funds and not as a duplicate. Both write nothing.
- `dev seed` is not wired to the command line yet. It needs the stack of milestone 2 to write to.

## 5. How to break it

- Remove `FOR UPDATE` from step 1: `test_two_payouts_of_the_whole_balance_pay_out_once` fails, because the second payout passes its check on a stale balance and hits the database's `CHECK`.
- Lock accounts in line order: `test_accounts_are_locked_in_ascending_id_order_whatever_the_line_order` fails with `LockNotAvailable`.
- Both were tried while the tests were written, and both tests failed as described.
- Skip a counter update, or the balance check: the traffic tests and the property test fail.

## 6. Interview questions

1. **How does the seeder avoid deadlocks?** It locks the rows of all accounts of an entry first, in ascending id order. A second writer waits before it holds anything.
2. **Why check the balance in code when the database has a `CHECK`?** So that an ordinary shortage is a skipped entry, not an error. The `CHECK` is the backstop for a bug.
3. **What makes posting idempotent?** The unique business key and `ON CONFLICT DO NOTHING`. A reversal's key is built from the entry it reverses, so an entry is reversed once.
4. **What does the seed make repeatable?** The plan: which operations, on which accounts, with which ids. Not the outcome, because the connections interleave differently each time.
5. **How is a concurrency test made deterministic?** One writer is held before its commit; the test waits until the server reports the other as blocked on a lock, and only then continues.
