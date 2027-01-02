# 03: change capture

## In short

Debezium reads every committed change from Postgres's own log and sends it to Kafka, together with markers that say where each source transaction begins and ends. The place in the log from which it reads is created before the first row is written, so no change is ever missed at the start.

## What it does

**Change data capture** (CDC) turns the changes of a database into a stream of events. An event says which row changed, what it was before and what it is now.

Postgres writes every change to its **write-ahead log** (WAL) before it changes the table files, so that it can recover from a crash. Each position in that log has a number, the **log sequence number** (LSN), which only grows. Debezium reads this log. It does not query the tables.

## How it works

Three things in Postgres make this possible:

- **`wal_level=logical`** in [compose.yaml](../../compose.yaml). The log then holds enough to work out which rows changed.
- **A publication**, in [005_publication.sql](../../source/schema/005_publication.sql). It names the four captured tables.
- **A logical replication slot**, made by `create_slot` in [setup.py](../../source/schema/setup.py). A slot remembers how far a reader has got. Postgres keeps the log from there on, also while the reader is stopped.

Debezium's settings are in [application.properties](../../infra/debezium/application.properties). These matter most:

| Setting | Why |
| --- | --- |
| `snapshot.mode=no_data` | No first copy of the tables. The slot is older than every row |
| `slot.name=ledgerlake` | Debezium must use our slot and not make its own |
| `publication.autocreate.mode=disabled` | A wrong name stops Debezium, instead of publishing all tables |
| `skipped.operations=none` | By default a truncate would be dropped, and nobody would know |
| `decimal.handling.mode=string` | No column is a decimal, until somebody changes the type of an amount. It then arrives as text such as `100.00`, which S1 can read. By default it is encoded bytes |
| `provide.transaction.metadata=true` | Sends the BEGIN and END markers |

**Transaction markers.** For each source transaction, Debezium sends a BEGIN and an END to the topic `ledger.transaction`. The END marker has `event_count`, the number of change events in the transaction. Its id is the Postgres transaction id, a colon and an LSN. On an END marker that LSN lies just past the commit record, so it rises in commit order. Assembly is built on these two facts ([07](07-assembly.md)).

**One capture as events.** One insert on `journal_entries`, three on `journal_lines`, three updates on `accounts`, and two markers. A transaction that rolls back sends nothing.

**Delivery.** Debezium stores its position in a file. If it is killed, it starts again from the last stored position and sends some events a second time. It repeats and does not skip: this is **at-least-once** delivery.

## Why it is built this way

- **The log and not polling.** A query such as "all rows changed since" misses deletes and in-between states, and it cannot see transaction boundaries.
- **The slot first, no initial snapshot.** The alternative is to copy the tables first and then switch to the log. The copied rows belong to no source transaction, so assembly could not place them. The price: capture cannot be attached to a database that already has rows.
- **Debezium Server and not Kafka Connect.** One container is enough for one connector ([ADR-0001](../adr/0001-spike-pinned-versions-and-answers.md)).
- **`dev up` guards the slot.** Debezium creates a missing slot by itself, at the current position. Every earlier row would then be lost without an error. So `start_capture` in [stack.py](../../lake/stack.py) reads the slot name from Debezium's own file and refuses to start it if that slot does not exist. `create_slot` refuses to make a new slot once the source has rows.

## What breaks without it

| Without | What happens | Test |
| --- | --- | --- |
| The check before Debezium starts | A typing error in the slot name loses all earlier rows | `test_dev_up_does_not_start_debezium_without_its_slot` |
| The refusal to replace a lost slot | The gap is hidden | `test_a_lost_slot_is_not_created_again_once_there_are_rows` |
| `decimal.handling.mode=string` | After somebody has changed the type of an amount and put it back, S1 blocks every run | `test_a_changed_type_blocks_until_it_is_put_back` |
| At-least-once delivery | A killed Debezium leaves a hole | `test_debezium_killed_in_the_middle_of_a_source_transaction_costs_silver_nothing` |

One case is not prevented here. If somebody moves the slot forward by hand while Debezium is stopped, Debezium logs a warning and streams on. The next run finds the loss, because S1 and S2 compare silver with Postgres. [ADR-0005](../adr/0005-the-stack-and-dev-up.md) has the experiment, and `test_a_source_transaction_that_never_reached_bronze_blocks_the_run` covers the effect.

## Questions an interviewer may ask

1. **What does a replication slot cost?** Disk. Postgres keeps the log until the reader has confirmed it. By default there is no limit, so a slot that nobody reads can fill the disk. Here `dev down` deletes everything.
2. **Why is the id on a marker split at the colon?** The first part groups the events of a transaction. The second part differs from event to event, so the whole id cannot be used for grouping.
3. **Can you use the transaction id as an order?** No. Postgres gives out the id when a transaction first writes, not when it commits. The LSN of the END marker gives commit order.
4. **Why count END markers and never BEGIN markers?** If Debezium loses its stored position, it can send a second BEGIN for the same transaction. The spike showed this.
5. **What if someone switches `REPLICA IDENTITY FULL` off?** An ordinary account update then has no old image. C4 blocks the run, because nothing says what changed.
6. **What happens when the source schema changes?** Bronze keeps row images as JSON, so it still takes the events. The next run compares the schema with a contract, and blocks on anything but a new nullable column (check C5).

## Look for yourself

The slot, and whether Debezium is reading from it:

```powershell
docker compose exec -T source-db psql -U postgres -d ledger -c "SELECT slot_name, plugin, active, confirmed_flush_lsn FROM pg_replication_slots"
```

The last markers that arrived, with the number of events of each transaction:

```powershell
uv run ledgerlake query "SELECT lsn, source_tx_id, after ->> 'event_count' AS events FROM bronze.cdc_events WHERE source_table = '_transaction' AND op = 'END' ORDER BY lsn DESC LIMIT 5"
```
