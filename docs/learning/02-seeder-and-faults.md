# 02: the seeder and the faults

## In short

The seeder writes realistic ledger traffic to Postgres from several connections at the same time. On request it also writes data that is broken in a known way, so that the lake has something to catch.

## What it does

- `ledgerlake dev seed` makes a plan of captures, settlements, payouts and reversals from a random seed, and runs it on four connections by default.
- `ledgerlake dev fault <kind>` breaks one thing. Five kinds are written to Postgres and one to Kafka.

A **capture** is a card payment that the platform collects: the processor owes the platform, and the platform owes the merchant the amount less a fee. A **settlement** is the processor paying the platform. A **payout** is the platform paying the merchant. A **reversal** mirrors an earlier entry.

## How it works

**The plan.** `plan_traffic` in [traffic.py](../../source/seeder/traffic.py) is a pure function of the seed. It returns one list of operations per connection. `run_traffic` gives each list to a thread with its own connection.

**One entry.** `write_entry` in [posting.py](../../source/seeder/posting.py) is the write protocol. It is one database transaction:

1. Lock the rows of all accounts involved, in ascending id order, with `SELECT ... FOR UPDATE`.
2. Check that each merchant account can cover what the entry takes. If not, skip the entry.
3. Insert the entry with `ON CONFLICT (business_key) DO NOTHING`. If the key exists, stop: this event was written before.
4. Insert the lines.
5. Update the balance and version of each account.
6. Commit, in `post_entry`. The deferred triggers run now.

Step 3 makes posting **idempotent**: doing it twice has the same effect as doing it once. A reversal's key is built from the id of the entry that it reverses, so two connections that reverse the same entry meet on one key.

**The faults.** They are in [faults.py](../../source/seeder/faults.py) and [redelivery.py](../../source/seeder/redelivery.py).

| `dev fault` | What is wrong | How it gets in | What the lake does |
| --- | --- | --- | --- |
| `unbalanced` | Debits 100, credits 90 | Superuser with triggers off | Blocks the run on I1 and I6 |
| `missing-account` | A line on account `-1` | Superuser with triggers off | Quarantines the transaction on C3 |
| `missing-counters` | Balances are not updated | Ordinary session; Postgres accepts it | Blocks the run on I7 and S2 |
| `delete-line` | A sound entry, and then one of its two lines is deleted | The entry like any other; the delete by a superuser with triggers off | Blocks the run on C4 |
| `change-type` | `amount_minor` is a decimal and no longer an integer | The owner of the table changes the type, and an entry is written after that | Blocks the run on C5, before it reads anything |
| `redelivery` | Every message is sent again | Produced to Kafka once more | Bronze keeps both copies, silver one |

`restore-type` puts the integer back. The next run then publishes, and the entry that was written in between goes to quarantine on C2.

The order inside `change-type` matters ([ADR-0017](../adr/0017-late-lines-a-changed-type-and-a-deleted-line.md)). It funds its two merchants first and changes the type after that. What is written while the type is changed ends in quarantine, and the funding touches platform accounts.

"Triggers off" is `SET LOCAL session_replication_role = replica`. Ordinary triggers and foreign keys then do not fire, and `CHECK` and `UNIQUE` still hold. `LOCAL` ends the setting with the transaction.

## Why it is built this way

- **Several connections and not one.** One connection gives transactions in a neat row. Overlapping transactions are what assembly, commit order and the checkpoint have to deal with.
- **The plan is made first.** The alternative was to draw random numbers while running. A reversal would then depend on what is in the database at that moment, and the same seed would give another plan each time ([ADR-0004](../adr/0004-seeder-design.md)).
- **Threads and not `asyncio`.** The write protocol then reads from top to bottom.
- **Faults go in upstream.** Nothing writes a broken row into bronze. The fault takes the same way as any change, so the whole pipeline is tested and not only the check.
- **Faults use merchants of their own.** A quarantined transaction takes its accounts out of the balance check for good. With `BANK_CASH` that would hurt every later demonstration.

## What breaks without it

| Without | What happens | Test |
| --- | --- | --- |
| `FOR UPDATE` in step 1 | Two payouts both pass the balance check on a stale balance | `test_two_payouts_of_the_whole_balance_pay_out_once` |
| One lock order | Two writers each hold one account and wait for the other | `test_accounts_are_locked_in_ascending_id_order_whatever_the_line_order` |
| The unique business key | A repeated plan posts everything twice | `test_running_the_same_plan_again_posts_nothing_twice` |
| The key of a reversal | One entry is reversed twice | `test_two_connections_that_reverse_the_same_entry_write_one_reversal` |
| The order inside `change-type` | The funding of its merchants goes to quarantine, and platform accounts are degraded | `test_changed_type_and_back` |
| `LOCAL` in the fault session | Later writes on that connection skip the triggers | `test_the_triggers_are_back_on_after_a_fault` |

`test_random_traffic_keeps_the_ledger_rules` is a property test: it runs random plans and checks that every entry is balanced, no merchant is below zero and every cached balance equals its lines.

## Questions an interviewer may ask

1. **How do you avoid deadlocks between writers?** Each writer locks all its account rows first, in ascending id order. Two writers that share accounts meet at the lowest shared one, and the second waits there without holding a later one.
2. **Postgres has a `CHECK` on the balance. Why check in code as well?** So that an ordinary shortage is a skipped entry and not an error. The `CHECK` is the net under a bug.
3. **Is a run of traffic repeatable?** The plan is: same operations, ids and amounts. The outcome is not, because the threads interleave differently. A payout that was posted once can be refused the next time.
4. **How do you test a race without luck?** One writer is held before its commit. The test waits until Postgres reports that the second is waiting for a lock (`wait_until_blocked` in [concurrency.py](../../tests/source/concurrency.py)), and only then lets the first go on. If that state never comes, the test fails.
5. **Why can a superuser write an unbalanced entry but not a negative amount?** The balance rule is a trigger, and the amount rule is a `CHECK`. The replica setting switches off only triggers and foreign keys.

## Look for yourself

Run the same plan twice and compare the outcomes. In the second run, captures and settlements are all `duplicate`:

```powershell
uv run ledgerlake dev seed --seed 7 --operations 20
uv run ledgerlake dev seed --seed 7 --operations 20
```

`uv run ledgerlake dev fault missing-counters` writes a fault that Postgres accepts. The next `uv run ledgerlake run` is blocked by it. [11](11-quarantine-resolve-and-reports.md) says how to clear it.
