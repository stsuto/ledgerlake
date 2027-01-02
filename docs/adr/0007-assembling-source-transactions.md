# ADR-0007: assembling source transactions from bronze

Date: 2026-12-28. Status: accepted for milestone 2; the owner reviews it with the M2 check-in. Since milestone 5a the transaction id alone no longer decides which events belong together: ADR-0016.

## 1. Context

Bronze holds change events in the order they arrived. The events of one source transaction are spread over several topics, transactions overlap, and Debezium can send an event twice. A run must turn this into whole transactions in commit order, and from them into rows for three tables. The spec fixes the rules (steps 3 to 5 of a run). It leaves open what identifies an event exactly, what the code may assume about arrival, and what happens to a change that silver cannot take.

## 2. Options

**Where the logic runs**

- **A. SQL in DuckDB over bronze.** Short for the counting, awkward for "stop at the first incomplete one", and hard to test without tables.
- **B. Plain Python functions from rows to rows.** No I/O, so a property test can try hundreds of deliveries in seconds.

**Which change events a run looks at**

- **A. Those with an LSN above the cursor.** The obvious filter, and wrong: a transaction that commits after the cursor can have written rows before it.
- **B. Those whose transaction id has an END marker above the cursor.**

**A change silver cannot take**, such as a delete

- **A. Skip it and log it.** Silver then differs from the source, and the cursor moves past the evidence.
- **B. Raise, naming the source transaction.**

## 3. Decision

**B, B and B.**

- `lake/applier/assembly.py` has `assemble(rows, cursor)`. It sorts END markers by LSN, counts the distinct events of each transaction, and stops at the first transaction that is short. An event is identified by table, key and LSN. The key is part of it because one WAL record can hold several rows; the table, because one truncate can name several tables and has no key.
- More distinct events than the marker counts raises `ValueError`. The counting rule itself would then be wrong, and no result could be trusted.
- `lake/applier/silver_rows.py` has `silver_rows(transactions)`. A short table lists the operations silver takes; any other operation or table raises `UnsupportedChange`, with the transaction id. An update of `source_checkpoints` is refused too: nothing should ever make one. Since milestone 3b, check C4 names it before it gets here.
- Of each account only the newest image is kept, because an upsert rejects two rows with one key.
- Integers are checked by exact type. PyArrow stores 1.5 in an integer column as 1 and raises no error. The full row contracts, C1 to C3, come in milestone 3b.

**One assumption about arrival.** If bronze holds an END marker, it holds every earlier one. The transaction topic has one partition and the bronze writer reads it in order, so this holds. Change events may arrive in any order. The property test found this: with the markers shuffled as well, and several runs, a run applied a later transaction, moved the cursor, and an earlier transaction was lost.

## 4. Consequences

- A run is repeatable: the same rows and cursor give the same result, whatever the order of arrival.
- One transaction that never completes holds back everything after it. That is intended; the alternative publishes a ledger with a hole.
- Harder: a second partition on the transaction topic would break the assumption, and nothing in `assemble` could notice.
- Harder: an event of a pending transaction can be far below the cursor, so bronze has to be read by transaction id. `lake/applier/bronze_reader.py` does that, and `assemble` does not depend on it: more rows than needed change nothing.
- Until milestone 3b, an unsupported change stops every later run as well. There is no quarantine and no `resolve` yet.

## 5. How to break it

Each of these was tried, and the named test failed. The first five also fail the property test in `tests/property/test_assembly_properties.py`.

| Change | Unit test that fails |
| --- | --- |
| Count messages instead of distinct events | `test_a_repeated_event_does_not_stand_in_for_a_missing_one` |
| Filter events by the cursor | `test_an_event_below_the_cursor_belongs_to_a_transaction_that_commits_after_it` |
| Skip an incomplete transaction instead of stopping | `test_an_incomplete_transaction_blocks_the_complete_ones_after_it` |
| Order by transaction id | `test_commit_order_is_not_transaction_id_order` |
| Keep the first account image | `test_only_the_newest_image_of_an_account_is_kept` |
| Skip an unsupported change | `test_an_unsupported_change_is_refused` |

## 6. Interview questions

1. **How do you know a transaction is complete?** Its END marker counts its events. It is complete when that many distinct (table, key, LSN) events are in bronze.
2. **Why distinct?** After a restart Debezium sends some events again. Three messages can be two events, and the third event is still missing.
3. **Why not order by transaction id?** Postgres gives out the id when a transaction first writes, not when it commits. The LSN of the END marker rises in commit order.
4. **Why stop at an incomplete transaction?** The cursor is one number. Applying a later transaction would move it past the incomplete one, which would then never be applied.
5. **Can an event below the cursor still matter?** Yes. A long transaction writes early and commits late, so its events are chosen by transaction id.
