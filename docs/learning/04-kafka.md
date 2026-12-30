# 04: Kafka

## In short

Kafka stores the change events between Debezium and the bronze writer, so that each can stop without the other losing anything. There are five topics with one partition each, they keep their events for ever, and Kafka is never told how far the writer has read.

## What it does

A **topic** is a named log of messages. It is split into **partitions**, and Kafka keeps the order inside one partition only. Each message in a partition has a number, its **offset**, counted from 0. Reading a message does not remove it. The reader has to remember the next offset that it wants.

The topics, from [topics.py](../../lake/topics.py):

| Topic | Holds |
| --- | --- |
| `ledger.public.accounts` | Changes of accounts |
| `ledger.public.journal_entries` | New entries |
| `ledger.public.journal_lines` | New lines |
| `ledger.public.source_checkpoints` | The checkpoint rows of runs |
| `ledger.transaction` | BEGIN and END markers |

## How it works

- `create_topics` makes the topics that are missing. `dev up` calls it in step 4, before anything produces a message.
- Each topic has one partition and `retention.ms=-1`, which means that messages never expire.
- `KAFKA_AUTO_CREATE_TOPICS_ENABLE` is `false` in [compose.yaml](../../compose.yaml). A misspelled topic is an error and not a new, empty topic.
- There is one broker, which is also its own controller (KRaft mode, so there is no ZooKeeper). The image is the native build of Apache Kafka, so Debezium stays the only Java process.
- The broker listens under two addresses. Containers use `kafka:19092`. Programs on the host use `127.0.0.1` and the port from `.env`.

**What is ordered and what is not.** The changes of one table arrive in order. Two topics have no order between them. The lines of an entry can arrive before the entry, and the END marker before the lines. This is why the lake has to put transactions back together ([07](07-assembly.md)).

**No consumer group.** A consumer group is Kafka's way to share partitions between several readers and to store their offsets in Kafka. The bronze writer uses neither. It assigns itself all partitions, and it keeps its offsets in the Iceberg table ([05](05-bronze-writer.md)). The client library insists on a `group.id`, so the code sets one, but the writer never joins it and never commits an offset.

## Why it is built this way

- **A log in the middle, and not Debezium straight into Iceberg.** Bronze needs a stable position to say "I have everything up to here". A Kafka offset is one. It also lets a stopped writer catch up without holding back the log of Postgres.
- **One partition per topic.** Assembly assumes that if an END marker has arrived, every earlier one has too. That holds because the marker topic has one partition and the writer reads it in order. A second partition would break the assumption, and nothing in the code could notice ([ADR-0007](../adr/0007-assembling-source-transactions.md)). The price is that one reader does all the work, which is enough here.
- **Events are kept for ever.** Kafka's default is seven days. A writer that was stopped for longer would find its offsets gone.
- **`dev down` deletes all volumes together.** If only Kafka were reset, the offsets stored in bronze would point at other events.
- **Apache Kafka and not Redpanda.** The first draft had Redpanda. The project allows only open-source components without a license key.

## What breaks without it

| Without | What happens | Test |
| --- | --- | --- |
| One partition | Markers can arrive out of order, and a transaction is passed over | `test_the_five_topics_have_one_partition_each` |
| Unlimited retention | Old events disappear | `test_the_five_topics_keep_their_events_for_ever` |
| Automatic creation switched off | A wrong name makes an empty topic | `test_kafka_does_not_create_a_topic_that_dev_up_did_not_create` |
| Offsets kept out of Kafka | There are two places that say how far the writer is | `test_kafka_stores_no_offset_and_knows_no_group` |

If a stored offset no longer exists, the writer stops: `test_a_stored_offset_that_no_longer_exists_ends_the_writer`.

## Questions an interviewer may ask

1. **How would you scale this to more partitions?** The table topics could have more, because assembly does not depend on the order of change events. The marker topic could not, without another way to know that no earlier marker is missing. The writer already keeps an offset per partition.
2. **Does Kafka have transactions for exactly-once delivery?** Yes, between Kafka topics. The target here is an Iceberg table, which a Kafka transaction does not cover. So the offsets go into the same commit as the rows.
3. **How do you see how far behind the writer is?** Not with Kafka's own tools, because it stores no offset there. Its position is in the latest snapshot of `bronze.cdc_events`, and in its log at each start.
4. **What happens while Kafka is down?** Debezium cannot send, and Postgres keeps the log for it. The writer's client connects again by itself. A run waits for its checkpoint, gives up after a time limit, and leaves the published tables as they were.
5. **What if a topic is deleted and made again?** If the new topic is shorter than the stored offset, the writer stops. If it is longer, the writer cannot tell and reads on in the middle. That is a known limit, and the reason why `dev down` removes everything together.

## Look for yourself

What bronze has received from each topic. `messages` and `next_offset` are the same if there is no gap and no duplicate:

```powershell
uv run ledgerlake query "SELECT topic, count(*) AS messages, max(e.offset) + 1 AS next_offset FROM bronze.cdc_events e GROUP BY topic ORDER BY topic"
```

Send every message a second time, then ask again. Bronze has twice as many messages, and the next run changes no balance:

```powershell
uv run ledgerlake dev fault redelivery
```
