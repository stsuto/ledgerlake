# ADR-0016: two source transactions with the same id

Date: 2027-01-02. Status: accepted for milestone 5a; the owner reviews it with the M5 check-in.

## 1. Context

Postgres has 2^32 transaction ids that change capture can see, and then it starts again. Bronze is never cleaned up, so after that it holds an older source transaction with the same id as a new one. Until now events were grouped by id alone: the new transaction would seem to have more events than its END marker counts, and every run would stop with an error, for good. The spec fixes the rule for telling the two apart. It leaves open where the rule stands in the code, how the queries of the incident report follow it, and what happens where two such transactions cannot be told apart.

ADR-0007 has the assembly, ADR-0009 the cut of the id to 32 bits, ADR-0014 what a resolution is stored under.

## 2. Options

**How an event finds its transaction**

- **A. By id, and only events above the cursor.** Short, and wrong: a transaction that commits after the cursor can have written before it (ADR-0007).
- **B. By id, and only events after the last END marker with that id at or below the cursor.** Right for a run. `resolve` and the report would need a cursor too, and an old report would change its answer when the cursor moves.
- **C. By id, and then the first END marker with that id that is not before the event.** Needs no cursor. The same answer today and in a year.

**Two such transactions above the cursor**

- **A. Apply both.** Assembly could. But I7, C4's result and the findings of the report use the id as the key of a transaction inside one run.
- **B. Stop with an error that names the id, before anything is written.**

## 3. Decision

**C and B.**

- `end_of` in `lake/applier/assembly.py` is the rule, in one line of code. `assemble` and `events_of`, which feeds `resolve`, both call it.
- `pending_rows` in `lake/applier/bronze_reader.py` reads the END markers at or below the cursor as well, if they have one of the ids that the run takes. Without them, nothing would say where the older transaction ends.
- `belongs_to` in `lake/audit/reproduce.py` is the same rule in SQL: no END marker with this id lies between the event and its own marker. The queries of the checks and the one that shows a source transaction use it.
- `ReusedTransactionId` is the error. `assemble` raises it, and so does `end_marker`, which looks for a single transaction. Without the second, a run whose checkpoint has the id of a transaction that is still waiting could take that one for its checkpoint, and `resolve` could clear the wrong one.
- `ledgerlake run` and `ledgerlake resolve` print the error as a message and exit with 1. The run has written its checkpoint to Postgres by then. In the lake it has done what every run does first: finished a publish that was interrupted, if there was one, and dropped the audit branches of earlier runs. It adds no snapshot, no run record and no branch of its own. Spec 0.13 said "writes nothing to the lake". The verifier showed that this is not so after an earlier run, and the owner chose to reword the criterion (spec 0.14).

## 4. Consequences

- The rule is written twice, in Python and in SQL. A test compares the two on one bronze.
- A run reads bronze three times and not twice. The third read is of END markers only.
- An event whose END marker has not arrived belongs to no transaction. Before, it counted for an older one with its id.
- Harder: two such transactions between two runs stop every later run, and no command helps. That takes 2^32 transactions in which nobody runs the lake. At a thousand transactions a second it is seven weeks.
- No test can make Postgres use an id twice. The tests write the bronze themselves: the recorded stream, in which a later transaction has the id of an earlier one.

## 5. How to break it

Each of these was tried, and the named tests failed. They are in `tests/integration/test_reused_transaction_id.py`, except where a path is given.

| Change | Test that fails |
| --- | --- |
| `assemble`: group by id alone | `test_a_run_applies_the_newer_transaction_whole_and_nothing_of_the_older_one`, and four in `tests/unit/test_assembly.py` |
| `pending_rows`: do not read the earlier END markers | `test_a_run_applies_the_newer_transaction_whole_and_nothing_of_the_older_one`, `test_resolve_and_the_report_show_the_newer_transaction_only` |
| `events_of`: select by id alone | `test_resolve_and_the_report_show_the_newer_transaction_only` |
| `belongs_to`: select by id alone | `test_resolve_and_the_report_show_the_newer_transaction_only` |
| `end_marker`: take the one with the lowest LSN, and do not raise | `test_a_run_does_not_take_another_transaction_for_its_checkpoint`, `test_with_both_above_the_cursor_the_run_stops_and_writes_nothing` |
| The run: append a `blocked` record when it meets the error | `test_with_both_above_the_cursor_the_run_stops_and_writes_nothing`, `test_after_an_earlier_run_the_run_stops_and_only_the_old_branches_are_gone`, `test_a_run_does_not_take_another_transaction_for_its_checkpoint` |
| `assemble`: do not raise on two above the cursor | `tests/unit/test_assembly.py`: `test_two_transactions_with_one_id_above_the_cursor_are_an_error` |

## 6. Interview questions

1. **Why can a transaction id come twice?** Postgres counts with 64 bits inside and sends 32 of them in its change stream. After 2^32 transactions the 32 bits repeat.
2. **How do you tell the two apart?** By position. The older one ended before the newer one began, so its END marker lies between the older one's events and the newer one's. An event belongs to the first END marker with its id that follows it.
3. **Why not simply take the events above the cursor?** A long transaction writes early and commits late. Its first events can be below the cursor, and they would be lost.
4. **Why stop if both are above the cursor?** Inside one run the id names a transaction: in the checks, in the report and in `resolve`. Two with one name would make a report that points at the wrong one.
5. **How do you test something that takes four billion transactions?** The rule looks only at bronze. The test takes a real recorded stream, gives a later transaction the id of an earlier one, and publishes the two in two runs.
