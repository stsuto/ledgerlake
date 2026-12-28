# ADR-0006: the bronze writer: offsets in the snapshot, and an exit for everything unexpected

Date: 2026-12-28. Status: accepted for milestone 2; the owner reviews it with the M2 check-in.

## 1. Context

Every change event must land in `bronze.cdc_events` exactly once, also when the writer dies between two steps or two writers run at the same time. The spec fixes the rules: offsets in the snapshot properties, no consumer group, no commit retries, exit after an error. It leaves open how the Kafka client reports a lost offset, how the writer lives with storage credentials that expire, and how a crash is tested without depending on timing.

## 2. Options

**Where the offsets live**

- **A. In Kafka, in a consumer group.** Two systems to commit to. A crash between them repeats a batch or skips one, depending on the order.
- **B. In a second Iceberg table or a file.** The same gap, between two commits.
- **C. In the properties of the snapshot that adds the rows.** One commit.

**What to do after a commit error**

- **A. Retry in the process.** It must first find out whether the commit happened, which is what a start does anyway.
- **B. Exit, and let the restart read the table.** One recovery path for every error.

**A stored offset that no longer exists**

- **A. Compare the offsets with Kafka's first and last offset at the start.** Says nothing about records deleted later.
- **B. `auto.offset.reset=error`, and treat every error message as the end.**

**Storage credentials, which expire after an hour**

- **A. Let the writer fail and restart each hour.** The restart policy allows five failures.
- **B. Refresh the table object before it expires.** That also refreshes the metadata, and a late writer could then commit.
- **C. Load the table again and take only its credentials.**

## 3. Decision

**C, B, B and C.** All of it is in `lake/bronze/writer.py`.

- One batch is one append. Its snapshot has `ledgerlake.offsets`, for example `{"ledger.public.accounts/0": 17, ...}`, with the next offset of every partition, including those that were idle.
- The table object is loaded once, together with its offsets, and its metadata is never refreshed. A commit says "`main` is still the snapshot I know". If another writer has committed since, the catalog refuses, and `commit.retry.num-retries=0` keeps PyIceberg from trying again on newer metadata.
- An empty table starts at offset 0, not at "the earliest offset". If the first messages are already gone, that is an error too.
- A batch ends at 1000 messages or after two seconds. SIGTERM only sets a flag, so the batch in progress is committed first. A stop before the handler exists ends the process at once (exit code 143); nothing is in progress then. For that, the container has an init as process 1 (`init: true`), because the kernel drops the signal for a process 1 without a handler.
- The process ends with a non-zero code on: a commit error, any error the client reports for a partition, a table with rows but without an offset for some partition, a topic that does not exist, and a message without Debezium's shape.

What the Kafka client really does (confluent-kafka 2.16.2, seen in experiments against the stack's broker):

- An offset below the first record and an offset past the end look the same: one message whose `error()` is `_AUTO_OFFSET_RESET`, "Broker: Offset out of range". A wrong offset on one topic arrives in the same batch as good messages of another.
- The error comes **once**. After it the client stays silent about that partition. Skipping the message would lose the partition without another sign.
- A topic that does not exist gave no error within 40 seconds. The writer therefore looks for its topics at the start.
- While the broker is down, the client reports no message error. It reconnects by itself and continues at the right offset.

## 4. Consequences

- Kafka's own tools show no lag for the writer. Its position is in the table's latest snapshot.
- Nobody else may commit to bronze, not even a compaction: a snapshot without offsets stops the writer. Small files and snapshots therefore add up; the MVP accepts that.
- One bad message stops the pipeline until a person looks. The event stays in Kafka.
- If a topic is deleted and made again with **more** messages than the stored offset, the writer cannot tell and continues in the middle. This is why `dev down` removes all volumes together.
- With several topics, events of a healthy topic can still be committed before the error of another one arrives. They are committed correctly, with their offsets.
- The renewal of the credentials was also seen for real: a writer under light traffic made 334 commits in 83 minutes, 23 minutes past the end of its first credentials, without a restart. The tests simulate the expiry.
- After an append that fails, data files that no snapshot names can stay in object storage. Nothing removes them.
- On the owner's machine a container gets one second to stop, not Docker's documented ten. `compose.yaml` sets `stop_grace_period`. A kill would lose nothing, but it would look like a crash.

## 5. How to break it

The tests are in `tests/integration/test_bronze_writer.py`, against the real Kafka, catalog and object store. Each change below was made, and the named test failed:

| Change | What fails |
| --- | --- |
| Remove `commit.retry.num-retries=0`, or refresh the table before each append | `test_of_two_writers_on_the_same_offsets_the_late_one_fails` |
| Take the metadata too when the credentials are renewed | `test_renewing_credentials_does_not_let_a_late_writer_in` |
| Never renew the credentials | `test_expired_storage_credentials_are_renewed` |
| Store only the offsets that moved | Six integration tests, the restart and the crash test among them |
| Write the offsets in a commit of their own | `test_a_writer_killed_right_after_its_commit_leaves_no_duplicate_and_no_gap` |
| Put the crash point before the commit | The same test: it checks that the killed writer's rows are there |
| `auto.offset.reset` set to `earliest` or `latest`, or error messages skipped | `test_a_stored_offset_that_no_longer_exists_ends_the_writer` |
| Start at 0 when a table with rows has no offsets | `test_a_table_with_rows_but_no_offsets_ends_the_writer` |
| Catch commit errors and go on | `test_a_commit_error_ends_the_loop` (unit) |
| Remove the signal handler | `test_docker_stop_ends_the_container_cleanly`: exit code 143 |

The two-writer test needs no timing: both writers read their offsets before either commits. The crash test runs a real process, which ends itself at the crash point.

## 6. Interview questions

1. **Why is this exactly once?** Rows and offsets are one atomic commit. After a crash the table has both or neither, and the restart continues from what it has. It is exactly once per Kafka position; if Debezium sends a change twice, both events are in bronze and the applier removes one.
2. **What if the response to a commit is lost?** The writer does not know whether it happened, so it exits. The restart reads the latest snapshot: either the offsets have moved or they have not, and both are right.
3. **What stops two writers?** Optimistic concurrency. Each commit names the snapshot it builds on, and the catalog accepts only one commit per snapshot. The other writer fails and exits.
4. **Why switch retries off? They are safe for ordinary appends.** A retry puts the same rows on top of newer metadata. That is right when the rows are independent of the table's state. Here they are not: the offsets were read from the older snapshot.
5. **Why no consumer group?** A group shares partitions between consumers and stores offsets in Kafka. There is one writer, and the offsets must be in the table.
