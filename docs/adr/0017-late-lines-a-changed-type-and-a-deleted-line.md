# ADR-0017: late lines, a changed type and a deleted line

Date: 2027-01-02. Status: accepted for milestone 5a; the owner reviews it with the M5 check-in.

## 1. Context

Milestone 5a plays three more failures on the real pipeline: journal lines that arrive after everything else (scenario 6), a changed column type in the source (scenario 8) and a deleted journal line (scenario 9). The run could deal with all three already. What was missing is a way to cause them, and one setting of Debezium. The spec relies on three things that were only read in documentation, and it leaves open how the faults are built.

ADR-0006 has the bronze writer, ADR-0009 the checkpoint, ADR-0011 C4 and the row contracts, ADR-0012 the arithmetic of the quarantined set.

## 2. Options

**How the lines are held back**

- **A. Pause the broker.** Then the checkpoint does not arrive either, and the run says something else.
- **B. A switch in the bronze writer.** Code in the product that only a test needs. The owner decided against it.
- **C. The ordinary `BronzeWriter` with four topics in place of five,** started by the test.

**How an amount arrives while its column is a decimal**

- **A. Debezium's default.** Base64 of the bytes of the number. C2 refuses it, so the entry goes to quarantine. But S1 then has to take its amount off the checkpoint's, cannot read it, and blocks every later run.
- **B. `double`.** A float, for money.
- **C. `string`.** Text such as `100.00`. C2 refuses it too, and S1 can read it.

**How the entries of the two new faults are written**

- **A. With SQL of their own,** as the three older faults are.
- **B. With `post_entry`, the seeder's own function.** In both faults the entry itself is sound.

## 3. Decision

**C, C and B.**

What was run first, on a stack of its own (Debezium Server 3.8.0.Final, Postgres 18.7):

| Question | Result |
| --- | --- |
| What does an amount look like while the column is `numeric(20,2)`, and once it is `bigint` again? | `'100.00'` as text, then `200` as a number. Debezium was not restarted |
| Does `ALTER TABLE` work as `ledger_owner`, and does the rewrite of the table reach the lines topic? | It works in both directions. The topic got two events for the entry written in between, two for the one written afterwards, and none for the rewrites |
| How long does a checkpoint take to reach bronze through a writer without the lines topic? | 1.9 to 2.2 seconds in 20 attempts on the owner's machine, each after a little traffic. Scenario 6 allows 15 |

- **Scenario 6** is in `tests/scenarios/test_06_out_of_order.py`. The container stops, and the writer with four topics runs in a thread of the test, because the run's own checkpoint has to arrive through it. It starts only after a full writer has committed: every commit carries on the stored offset of the lines topic. The container starts again in a `finally`.
- **`change-type`** opens and funds its two merchants, then changes the type, then writes the entry. In another order the funding would go to quarantine, and it touches platform accounts. For the same reason it refuses to run while the type is changed already. `restore-type` puts `bigint` back.
- **`delete-line`** is two functions, `post_balanced_entry` and `delete_line`, and `dev fault` calls one after the other. The test puts a run between them, for a line that is published already.
- **The demo's comparison with Postgres counts both directions now.** `silver_is_the_source` in `lake/demo.py` knew only rows that are in Postgres and not in silver. A quarantined delete is the other way round. The handoff had left this for milestone 5b, where the demo plays scenario 9. It could not wait: a test plays the demo on the stack on which scenario 9 has run, and so can a person who has used `delete-line`.

## 4. Consequences

- After a quarantined delete, silver has a line that the source lacks, for good. Its account is degraded. The other account of the entry is not.
- While the type is changed, whatever is written goes to quarantine later, traffic of `dev seed` included. The platform accounts would then be degraded.
- The fault writes whole amounts, as the spec says. Postgres rounds an amount with a fraction when the type is put back, and S1 has to round the text in the same way. The verifier tried `100.50`: both make it 101, and the run passes S1 (`tests/verification/test_m5a_the_type_changed_and_an_amount_with_a_fraction.py`). Other fractions were not tried.
- A stack that was started before this change keeps the old setting until Debezium's container is made again, for example with `dev down` and `dev up`. On such a stack, `change-type` and `restore-type` end with S1 blocking every run for good.
- Scenario 6 waits 15 seconds for a run to give up. No faster machine shortens that.
- Harder: the faults leave their traces on a stack for good, so the helpers of the scenario tests have to know which entry of a fault is published and which is not.

## 5. How to break it

Each of these was tried, and the named tests failed.

| Change | Test that fails, and what was seen |
| --- | --- |
| Leave `decimal.handling.mode` at its default | `test_a_changed_type_blocks_until_it_is_put_back`. The amount arrives as `JxA=`, and after the type is put back S1 alone blocks the run |
| `change-type`: change the type before the merchants are funded | `tests/source/test_faults.py`: `test_changed_type_and_back` |
| C4: let a delete through | `test_a_deleted_line_blocks_until_the_delete_is_resolved`, both cases. The run is still blocked, by `UnsupportedChange`, but without an incident report |
| `assemble`: skip an incomplete transaction and go on | `test_a_run_waits_for_lines_that_are_late_and_publishes_nothing_without_them`. S1 and S2 then block the run, and blame the data |
| The demo: do not count a quarantined delete | `test_a_deleted_line_blocks_until_the_delete_is_resolved`, tried with the published line |

## 6. Interview questions

1. **The lines of an entry arrive a minute after the entry. What does a reader see?** Nothing of either. The entry's transaction is incomplete, so the run stops before it and publishes nothing. When the lines are there, the next run applies everything.
2. **Why does that run leave no record?** It has found out nothing about the data, only that it is not here yet. A record says what a run has judged.
3. **Somebody turns an integer column into a decimal. Where is it noticed?** In the checkpoint, before any row is read: C5 compares the schema with the contract. `resolve` cannot help, because no single transaction is at fault.
4. **Why does one Debezium setting matter for that?** The entry written in the meantime is in Postgres and never in silver. S1 has to subtract its amount, and can do that only if it can read it.
5. **A line is deleted in the source. Why does silver keep it?** The journal is append-only, so the delete is what is wrong. A person confirms that with `resolve`, the delete goes to quarantine, and from then on S1 expects one line more in silver than in the source.
