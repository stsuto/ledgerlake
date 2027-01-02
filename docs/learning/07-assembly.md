# 07: assembling source transactions

## In short

Bronze has events in the order in which they arrived, spread over topics and sometimes repeated. Assembly turns them back into whole source transactions, in the order in which Postgres committed them.

## What it does

A **source transaction** is one database transaction in Postgres. For the seeder that is one journal entry with its lines and balance updates. Half of one is an unbalanced ledger, so a run applies a transaction whole or not at all.

The input is rows of `bronze.cdc_events` and a **cursor**. The cursor is one number: the LSN of the END marker of the last transaction that was applied. An LSN is a position in Postgres's log ([03](03-change-capture.md)). The output is a list of complete transactions after the cursor.

## How it works

**Reading.** `pending_rows` in [bronze_reader.py](../../lake/applier/bronze_reader.py) first reads the END markers above the cursor. Then it reads every event with one of their transaction ids, and every older END marker with one of these ids. All reads use one snapshot, because the bronze writer may commit in between.

**Assembling.** `assemble` in [assembly.py](../../lake/applier/assembly.py) is a pure function: rows in, transactions out, no reading or writing.

1. Collect the END markers above the cursor, by LSN. A marker that arrived twice counts once.
2. Find for each event the transaction that it belongs to (`end_of`, see below), and collect the events of those after the cursor. An event is identified by table, key and LSN, so a repeated one counts once.
3. Go through the markers in LSN order, which is commit order. Compare the number of distinct events with the marker's `event_count`.
4. If they are equal, the transaction is **complete**. If some are missing, stop. If there are more than the marker counts, raise an error: the counting rule itself would be wrong.

**From transactions to rows.** `silver_rows` in [silver_rows.py](../../lake/applier/silver_rows.py) makes the rows for the three silver tables. Entries and lines are appended. An account changes, so only its newest row is kept: an upsert (update or insert) does not accept two rows with one key. Any operation that silver cannot take raises `UnsupportedChange`, although the checks before it should have caught it.

### Four details that matter

- **Events are chosen by transaction id and not by LSN.** Transactions overlap. A long one writes early and commits late, so its events can lie below the cursor while its END marker lies above. A filter on the LSN of the events would lose them.
- **Stop at the first incomplete transaction, do not skip it.** The cursor is one number. If a later transaction were applied, the cursor would pass the incomplete one, and no run would look at it again.
- **The one assumption.** If an END marker is in bronze, so is every earlier one. This holds because the marker topic has one partition and the writer reads it in order.

- **The transaction id alone is not enough.** Postgres uses its ids again after 2^32 transactions, and bronze then has an older transaction with the same id. So an event belongs to the *first END marker with its id that is not before the event*. The older transaction ended before the newer one began, so its marker lies between the two and takes its own events. `resolve` and the queries in the incident report follow the same rule.

If both transactions are above the cursor, the run stops with `ReusedTransactionId`. It applies nothing and leaves no run record. The checks and the report use the id as the name of a transaction, and two with one name would point at the wrong one ([ADR-0016](../adr/0016-two-source-transactions-with-one-id.md)).

## Why it is built this way

- **Plain Python and not SQL.** Counting is short in SQL, but "stop at the first incomplete one" is awkward. A pure function can also be tested with a thousand random deliveries in little time ([ADR-0007](../adr/0007-assembling-source-transactions.md)).
- **Debezium's count and not a waiting time.** "Wait ten seconds, then assume that everything is here" is wrong on a slow day. The count says it for certain.
- **Removing duplicates here and not in bronze.** Bronze stays a true record of what Kafka delivered. Whether two messages are one change is a question about the source.

## What breaks without it

| Change | What happens | Test |
| --- | --- | --- |
| Count messages and not distinct events | A repeated event stands in for a missing one | `test_a_repeated_event_does_not_stand_in_for_a_missing_one` |
| Filter events by the cursor | Early events of a late transaction are lost | `test_an_event_below_the_cursor_belongs_to_a_transaction_that_commits_after_it` |
| Skip an incomplete transaction | It is never applied | `test_an_incomplete_transaction_blocks_the_complete_ones_after_it` |
| Order by transaction id | An old balance can overwrite a newer one | `test_commit_order_is_not_transaction_id_order` |
| Group events by id alone | Events of an older transaction with the same id are counted too, and every run stops | `test_a_run_applies_the_newer_transaction_whole_and_nothing_of_the_older_one` |
| Keep the first account image | Silver has an old balance | `test_only_the_newest_image_of_an_account_is_kept` |

The strongest test is `test_any_reordering_and_repetition_gives_the_same_silver_rows` in [test_assembly_properties.py](../../tests/property/test_assembly_properties.py). It takes a recorded stream, delivers it in random orders with random repeats, and cuts it into several runs. Silver must be the same each time. The test found the assumption about the markers: with the markers shuffled over several runs, a transaction was lost.

On the real pipeline, scenario 1 sends every message again, once before a run and once after it: `test_events_delivered_twice_are_applied_once`.

## Questions an interviewer may ask

1. **How do you know that a transaction has arrived completely?** Its END marker counts its events. It is complete when bronze has that many distinct events for its id.
2. **Why is the key part of an event's identity? Is the LSN not enough?** One log record can hold several rows, which then share an LSN. The table is part of it too, because one truncate can name several tables and has no key.
3. **Can one stuck transaction hold up everything?** Yes, on purpose. The alternative is a published ledger with a hole. The run waits, and then fails with a message that names the transaction.
4. **Why is the cursor an LSN and not a time?** Two commits can have the same time, and clocks can jump. The LSN of the END marker is unique and rises in commit order.
5. **What if a transaction id comes twice?** Then position decides. An event belongs to the first END marker with its id that follows it, so the older transaction keeps its events.
6. **Where is the cursor stored?** In the latest `complete` record of `ops.audit_runs`. It moves only when a publish has finished, so a run that failed is simply repeated.

## Look for yourself

Compare what a marker counts with what bronze has. After `dev fault redelivery`, `messages` is higher than `distinct_events`:

```powershell
uv run ledgerlake query "SELECT source_tx_id, count(*) AS messages, count(DISTINCT (source_table, key, lsn)) AS distinct_events FROM bronze.cdc_events WHERE source_table <> '_transaction' GROUP BY source_tx_id ORDER BY source_tx_id DESC LIMIT 5"
```

The unit tests read like a list of the rules, and need no container:

```powershell
uv run ledgerlake dev test -- tests/unit/test_assembly.py -v
```
