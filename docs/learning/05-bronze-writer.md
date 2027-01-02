# 05: the bronze writer

## In short

The bronze writer copies every Kafka message into the Iceberg table `bronze.cdc_events`, each one exactly once. It can do that because the rows and the position in Kafka are stored in the same commit.

## What it does

**Bronze** is the raw layer: every event as it arrived, never changed and never deleted. One message is one row. The columns are the same for every source table: which table, which operation, the position in Postgres, the position in Kafka, and the old and new row as JSON text.

**Exactly once** has a narrow meaning here: each (topic, partition, offset) is in bronze once. If Debezium sends the same change twice, those are two messages with two offsets, and bronze keeps both. Assembly drops the second one ([07](07-assembly.md)).

## How it works

Everything is in [writer.py](../../lake/bronze/writer.py), apart from the shape of a row, which is `to_row` in [envelope.py](../../lake/bronze/envelope.py).

1. **Start.** `BronzeWriter.__init__` loads the table once and reads the property `ledgerlake.offsets` of its latest snapshot. A **snapshot** is one committed version of an Iceberg table. `starting_offsets` turns the property into a next offset for each partition. An empty table starts at 0.
2. **Read.** `write_batch` waits for up to 1000 messages or two seconds.
3. **Commit.** `_commit` appends the rows, and gives the new snapshot the next offset of every partition, including those with no new message. Rows and offsets are one Iceberg commit, so the table has both or neither.
4. **Repeat,** until SIGTERM. The signal handler only sets a flag, so a stop never cuts a commit in two.

**It never repairs, it stops.** The process ends on a commit error, on any error that Kafka reports for a partition, on a missing topic, on a message that does not look like Debezium's, and on a table that has rows but no offsets. Docker starts it again, at most five times. The restart believes only what the table says. So there is one recovery path for every failure.

**A lost response.** The catalog may have accepted a commit although the answer never came back. The writer cannot know, so it does not try again. The restart reads the offsets: either they have moved or they have not, and both are right.

**Two writers at once.** Each commit says "`main` is still the snapshot I know". The catalog accepts only one commit per snapshot, so the later writer fails. This is **optimistic concurrency**: nobody takes a lock, and a conflict is found at the commit.

**No commit retries.** PyIceberg normally tries a conflicting commit again, up to four times, on newer metadata. That is right for rows that do not depend on the table's state. These rows do: their offsets were read from the older snapshot. A retry would append them a second time. So the table has `commit.retry.num-retries=0` (`NO_COMMIT_RETRIES` in [tables.py](../../lake/tables.py)).

**Credentials.** The catalog's keys for object storage expire after an hour. `_renew_credentials` loads the table again and takes only the keys. Taking the newer metadata too would switch off the protection against a second writer.

## Why it is built this way

- **Offsets in the snapshot and not in Kafka.** With a consumer group there are two commits, one to Iceberg and one to Kafka. A crash between them repeats a batch or skips one, depending on the order. [ADR-0006](../adr/0006-bronze-writer.md) has the options.
- **Every snapshot has all the offsets.** A start reads the latest snapshot only. A partition that was left out would have no position.
- **`auto.offset.reset=error`.** The client's default is to jump to the end of the topic if an offset is gone. That skips data and says nothing.
- **JSON and not typed columns.** A change of the source schema cannot break bronze. Types appear only in silver.

## What breaks without it

| Without | What happens | Test |
| --- | --- | --- |
| Offsets in the same commit | A crash after the commit repeats the batch | `test_a_writer_killed_right_after_its_commit_leaves_no_duplicate_and_no_gap` |
| No retries | A second writer appends the same offsets again | `test_of_two_writers_on_the_same_offsets_the_late_one_fails` |
| Exit after an unknown result | The batch is written twice, or not at all | `test_a_lost_commit_response_ends_the_writer_and_the_restart_does_not_repeat_it` |
| Taking only the credentials | A late writer gets in | `test_renewing_credentials_does_not_let_a_late_writer_in` |
| An error for a lost offset | A silent gap | `test_a_stored_offset_that_no_longer_exists_ends_the_writer` |

Scenario 2 shows the crash on the real pipeline, from Postgres to silver: `test_a_writer_killed_after_its_commit_leaves_no_duplicate`. The process ends itself at a named **crash point** right after the commit ([crashpoints.py](../../lake/crashpoints.py)), so the test needs no timing.

Scenario 6 uses the same writer in another way: `test_a_run_waits_for_lines_that_are_late_and_publishes_nothing_without_them` ([ADR-0017](../adr/0017-late-lines-a-changed-type-and-a-deleted-line.md)). It takes the place of the container and gets four topics in place of five, so the journal lines stay in Kafka. Each commit carries on the stored offset of the topic that it does not read, and so the usual writer finds its place again afterwards. That works only if a full writer has committed before. A first commit without the lines topic would store no offset for it, and the full writer would refuse to start.

## Questions an interviewer may ask

1. **How do you get exactly once without a distributed transaction?** By having one commit and not two. The position is a property of the data's own snapshot. After any crash, the table itself says what it has.
2. **Is it exactly once from Postgres to bronze?** No. Debezium delivers at least once. Bronze has each Kafka message once, and the applier removes changes that were sent twice.
3. **Why is it safe that the process just exits?** Nothing important is in its memory. The messages are in Kafka and the position is in the table.
4. **What does this design cost?** Any foreign commit to the table stops the writer, even a compaction, because its snapshot has no offsets. Small files add up, and the MVP does not clean them.
5. **What does one bad message do?** It stops the pipeline until a person looks. The message stays in Kafka. That is on purpose: storing something that was not understood is worse.
6. **Why poll with a time limit and a size limit?** Each commit makes a file and a snapshot, so tiny batches are expensive. The time limit keeps a quiet system up to date.

## Look for yourself

Where the writer started, and what it commits:

```powershell
docker compose --profile capture logs --tail 20 bronze-writer
```

The batches in bronze, newest first:

```powershell
uv run ledgerlake query "SELECT batch_id, count(*) AS events, min(ingested_at) AS ingested_at FROM bronze.cdc_events GROUP BY batch_id ORDER BY ingested_at DESC LIMIT 5"
```
