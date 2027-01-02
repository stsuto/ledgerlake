# 08: the checkpoint

## In short

At its start, a run writes one row into Postgres and, in the same transaction, reads the totals of the ledger. When that row arrives in the lake, the run knows exactly which transactions those totals include, and can compare silver with them to the last cent.

## What it does

The source moves all the time, and the lake lags behind. A comparison of "silver now" with "Postgres now" always shows a difference, and nobody could say whether it is an error. The checkpoint fixes one point in commit order. Everything before it must be in silver, and nothing after it.

It also answers a second question: how long must a run wait for data? Until its own row has arrived and everything before it is complete.

## How it works

Everything is in [checkpoint.py](../../lake/applier/checkpoint.py).

**Taking it.** `take_checkpoint` runs one transaction as the role `ledger_run`:

1. `LOCK TABLE journal_entries, journal_lines, accounts IN SHARE MODE`. This waits for every transaction that has written to these tables, and holds back new writes until the checkpoint commits. Reading goes on.
2. Compare the source schema with the contract. This is check C5, and it runs in Postgres. If it fails, the transaction rolls back and the run is blocked.
3. Read the number of lines, the debit and credit totals per currency, and every account's `balance_minor`.
4. Insert the numbers as one row in `source_checkpoints`, and commit.

**Waiting for it.** Debezium captures the row like any other. `wait_for_checkpoint` looks for the END marker of the checkpoint's transaction, and then assembles everything from the cursor up to it ([07](07-assembly.md)). Assembly stops at the first incomplete transaction. So if the result reaches the checkpoint, everything before it is complete too.

**Comparing.** Checks S1 and S2 compare the snapshots that the run wants to publish with the numbers that it read in step 3. S1 compares the line count and the totals, S2 every account's balance.

**Time limits.** `limit_lock_wait` puts a limit on the wait for each lock, and `wait_for_checkpoint` has the same limit for the arrival. The default is 120 seconds, and `ledgerlake run --checkpoint-timeout` changes it. A run that gives up exits with an error, writes no run record of its own and publishes nothing of its own.

## Why it is built this way

- **Locks and not a `REPEATABLE READ` snapshot.** A snapshot's numbers agree with each other. But a transaction that is open at that moment is not in them and can still commit before the checkpoint row. It would then be in silver and not in the numbers. The lock waits for it, so every transaction is wholly before or wholly after ([ADR-0009](../adr/0009-checkpoint-and-source-consistency.md)).
- **A row and not a timestamp.** The row takes the same way as the data. Its arrival proves something about the pipeline. A clock proves nothing about commit order.
- **The numbers from memory and not from the captured row.** That row has come through the pipeline that is being judged.
- **No allowed difference.** With a tolerance, a small real loss would pass.
- **The price.** All writers stand still for the length of the checkpoint, and each run stores every balance once more. That suits a small ledger and not one with millions of accounts.

## What breaks without it

| Without | What happens | Test |
| --- | --- | --- |
| The locks | A transaction is in some numbers and not in others | `test_a_checkpoint_waits_for_a_writer_and_then_includes_its_rows` |
| The common table order | Checkpoint and writer wait for each other for ever | `test_checkpoints_during_traffic_are_consistent_and_never_deadlock` |
| The limit on the lock wait | One forgotten session and one run stop the source | `test_a_run_gives_up_on_a_writer_that_stays_open_and_lets_the_others_go_on` |
| Waiting for everything before it | A late event is passed over | `test_a_run_waits_for_every_transaction_before_its_checkpoint` |
| Stopping at it | Newer rows are compared with older numbers | `test_a_run_stops_at_its_checkpoint` |
| S1 and S2 | A transaction that got lost on the way is never noticed | `test_a_source_transaction_that_never_reached_bronze_blocks_the_run` |

The last row is the reason for the whole component. If a complete transaction is missing, what is left is balanced and has no repeated key. No check that looks at silver alone can see it.

## Questions an interviewer may ask

1. **Why `SHARE` mode?** It conflicts with the lock that an insert, update or delete takes, and not with reading. So it waits for writers and holds them back, and queries go on.
2. **The seeder locks account rows first, and the checkpoint locks accounts last. Why is that no deadlock?** `SELECT ... FOR UPDATE` takes only a weak lock on the table, which does not conflict with `SHARE`. The table lock that conflicts comes with the first write, and all writers write in the order entries, lines, accounts. The checkpoint uses the same order.
3. **What does a run do when nothing has changed?** It still has its own checkpoint to apply. The three tables keep their snapshots, but the comparison runs. So an idle run tests the whole pipeline.
4. **What if a run dies after its checkpoint?** The row stays in Postgres. To the next run it is one more complete transaction, and the applier writes no silver row for it.
5. **Why does the code cut the transaction id to 32 bits?** Postgres counts with 64 bits inside, and change capture sends the lower 32. After 2^32 transactions a run would otherwise never find its own checkpoint. What happens when an id comes a second time is in [07](07-assembly.md).
6. **S1 fails and no other check does. What do you do?** Look at the pipeline and not at the data: Debezium, the slot, the bronze writer. The incident report says the same, and `resolve` does not apply.

## Look for yourself

The latest checkpoint as the source has it:

```powershell
docker compose exec -T source-db psql -U postgres -d ledger -c "SELECT id, line_count, totals, created_at FROM source_checkpoints ORDER BY created_at DESC LIMIT 1"
```

Watch a run give up. Stop the bronze writer, run with a short limit, and start the writer again:

```powershell
docker compose --profile capture stop bronze-writer
uv run ledgerlake run --checkpoint-timeout 5
docker compose --profile capture start bronze-writer
```
