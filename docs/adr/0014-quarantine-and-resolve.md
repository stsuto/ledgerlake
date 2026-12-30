# ADR-0014: quarantine, `resolve`, and what a run writes down when

Date: 2026-12-29. Status: accepted for milestone 3b; accepted by the owner. `--yes` was added in milestone 4, from question 2 of that check-in.

## 1. Context

A source transaction with a broken row must not reach silver, and must not stop the others either. One that fails the audit stops every run until a person clears it. In both cases the transaction is in Postgres for ever and not in silver, and the comparison with the source has to know that. The spec says where such transactions go and which of them count. It leaves open how a run that dies or is blocked half way is kept from counting, what exactly `resolve` promises, and how the faults are injected by hand.

ADR-0011 has the row contracts and C4, ADR-0012 the arithmetic of the quarantined set, ADR-0013 the incident report.

## 2. Options

**When rejected events are written**

- **A. After the publish.** A run that dies in between has published a gap that nothing explains: S1 would block every later run.
- **B. Before the branches are written, by every run, and counted only if the run completes.**

**What tells a resolved transaction from a later one with the same id**

- **A. The transaction id alone.** Postgres uses ids again after 2^32 transactions. The resolution would then quarantine a good transaction.
- **B. The id and the LSN of its END marker.**

**What keeps `resolve` and a run apart**

- **A. Nothing.** A run could publish the transaction between the look and the write. The person is told that it will be quarantined, and it is in silver.
- **B. The run's own lock.**

## 3. Decision

**B, B and B.**

- `lake/applier/quarantine.py` writes one row per event to `quarantine.rejected_events`, with the run id. Which rows count is a question to `ops.audit_runs`: those of `complete` runs. The `complete` record is the last write of a publish, so quarantine and silver change for a later run in the same moment.
- The order inside a run: set aside what is resolved, C4, the row contracts, write the rejected events, write the branches, audit, `publishing`.
- The cursor of a run is the END marker of its checkpoint and not of the last transaction it applied. It therefore moves past everything the run quarantined.
- `lake/applier/resolve.py` appends one row to `ops.resolutions` and changes nothing else. The next run does the rest. It takes the lock without waiting, and refuses while a `publishing` record is open, because the transaction could be in that publish.
- **`resolve` writes only with `--yes`.** Without it, the command shows what the transaction holds: its events by table, its business keys, its amounts and its balances. The spec's check stops an id that is not waiting. It cannot stop a mistyped id that is waiting too, and this shows it to the person before anything counts. The verifier of milestone 3b quarantined a sound transaction in this way. A question on the terminal ("are you sure?") was the alternative. It needs someone at the keyboard, and it would be answered without reading.
- Both ways call the same function, `resolve(..., write=...)`, so what is refused with `--yes` is refused without it.
- `ledgerlake dev fault <kind>` writes a fault from the command line. The scenarios call the same functions, and so will the demo.

**How it is tested.** A quarantine cannot be undone, and most end-to-end tests compare silver with the source row for row. Tests that quarantine something on the real pipeline therefore run on a second compose stack, `fault_stack`. The others use a lake of their own, fed with the recorded stream.

## 4. Consequences

- `quarantine.rejected_events` holds the same transaction once for every run that met it. A person who queries it has to filter by the complete runs, as the incident report's queries do.
- A mistaken `resolve` cannot be taken back once a run has completed. There is no command to undo it before that either.
- Harder: a transaction that is quarantined takes its followers with it. If a merchant's account is opened in a quarantined transaction, every later entry of that merchant fails C3 and is quarantined too.
- If change capture loses the transaction that opened an account, the entries on that account fail C3 and are quarantined. S1 is then satisfied and S2 skips accounts that the quarantine touches, so the first version would have published. S2 now blocks when the source has an account, silver lacks it, and its opening is not in quarantine.
- The stack tests need memory for two stacks, about 2.5 GiB.

## 5. How to break it

Each of these was tried, and the named tests failed. They are in `tests/integration/test_quarantine.py`, except where a path is given.

| Change | Test that fails |
| --- | --- |
| Count the quarantine of every run, also of blocked and dead ones | `test_a_blocked_run_does_not_count_what_it_quarantined`, `test_a_run_that_dies_after_it_wrote_to_quarantine_does_not_count` |
| Ignore the quarantine of earlier runs, or of this run, or do not write it | the same two, and `test_a_reversal_of_a_quarantined_entry_is_quarantined_in_a_later_run_too` |
| Apply what is resolved | `test_a_blocked_run_does_not_count_what_it_quarantined` |
| Go on when C4 fails | `test_an_illegal_change_blocks_before_anything_is_written` |
| Match a resolution by transaction id alone | `tests/unit/test_set_aside_resolved.py`: `test_a_later_transaction_with_the_same_id_is_not_resolved` |
| `resolve`: do not take the lock, or do not look for an open publish | `test_resolve_refuses_while_the_cursor_can_move` |
| `resolve`: accept an id below the cursor | `test_resolve_refuses_an_id_that_is_not_waiting` |
| `resolve`: append a second row for the same transaction | `test_a_transaction_is_resolved_once_and_with_a_reason` |
| `resolve`: write without `--yes` | `test_looking_at_a_transaction_writes_nothing_and_refuses_what_resolve_refuses`, and `tests/scenarios/test_03_unbalanced_entry.py` on the command itself |

## 6. Interview questions

1. **A blocked run has written to quarantine. Does the next one count that?** No. Rows count when their run is `complete`. The next run reads the same transactions and rejects them again.
2. **What if the run dies between the quarantine and the publish?** Nothing has happened: no `complete` record, so its rows are ignored and its cursor was never written.
3. **Why does `resolve` not write to quarantine itself?** Then two commands could change what S1 expects. It only records a decision, and one place, the run, acts on it.
4. **Why is a whole source transaction quarantined and not one row?** A source transaction is one journal entry with its lines and balances. Half of it is an unbalanced ledger.
5. **What does quarantine cost?** The accounts it touches are degraded: their balance in silver is no longer the source's, and I5 and S2 stop checking them. Clearing that means building silver again from bronze.
