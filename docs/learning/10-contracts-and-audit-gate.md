# 10: the row contracts and the audit gate

## In short

Fifteen checks stand between bronze and the published tables. A row that breaks its contract sends its source transaction to quarantine. A broken ledger rule, or a difference from Postgres, blocks the whole run.

## What it does

| Check | Asks | On failure |
| --- | --- | --- |
| C1 | Does the row have the right columns and types? | Quarantine |
| C2 | Are amount, side and currency allowed values? | Quarantine |
| C3 | Does everything that the row refers to exist? | Quarantine |
| C4 | Was anything changed that must never change? | Block |
| C5 | Is the source schema still the one we know? | Block |
| I1 | Is each entry balanced, in one currency? | Block |
| I2 | Does each entry have at least two lines? | Block |
| I3 | Is each business key there once? | Block |
| I4 | Is each entry reversed at most once? | Block |
| I5 | Is no merchant overdrawn? | Block |
| I6 | Do all debits equal all credits, per currency? | Block |
| I7 | Did each balance move by exactly its lines? | Block |
| I8 | Is each primary key there once? | Block |
| S1 | Do count and totals equal the checkpoint? | Block |
| S2 | Does each balance equal the checkpoint? | Block |

C checks are about rows and the schema, I checks about ledger rules (invariants), and S checks about agreement with the source.

## How it works

**C5 runs first,** in Postgres, in the checkpoint's transaction. The contract is `SOURCE_CONTRACT` in [source_schema.py](../../lake/audit/source_schema.py). A new nullable column passes. Anything else blocks the run before it reads bronze. Scenario 8 shows it with a changed type: `test_a_changed_type_blocks_until_it_is_put_back`. `resolve` cannot clear it, because no single transaction is at fault.

**C4 runs next,** on the change events, before anything is written. [C4.sql](../../lake/audit/checks/C4.sql) says what is allowed: inserts, and account updates in which only the three counters change. It returns everything else.

**C1 to C3** decide about each source transaction in commit order. `parse` in [contracts.py](../../lake/applier/contracts.py) holds one Pydantic model per table, for C1 and C2. `validate` in [validate.py](../../lake/applier/validate.py) adds C3. It keeps the ids of the entries and accounts that exist, starting from published silver. A transaction adds its ids only when it is accepted, so a reversal of a quarantined entry is quarantined too.

**The I and S checks** run in [gate.py](../../lake/audit/gate.py), on the branch snapshots. Each check is one SQL file in [checks/](../../lake/audit/checks/) that returns the rows breaking its rule. No rows means passed. `run_checks` runs all of them, also after a failure.

**Three checks that need explaining:**

- **I7** looks at one source transaction at a time: balance after minus balance before must equal the sum of its lines. It never looks at history, so it names the guilty transaction, and an old error does not come up again.
- **I8** exists because a balanced entry that was applied twice is still balanced. Only the repeated key shows it.
- **S2** makes two comparisons. The balance from the lines shows that the lines arrived. The cached balance shows that the newest account row did.

**S1, S2 and I5 know about the quarantine.** Two views, `quarantined_lines` and `degraded_accounts` in [views/](../../lake/audit/views/), describe what was left out. S1 takes exactly those lines off the checkpoint's numbers. I5 and S2 skip exactly the accounts that they touch.

## Why it is built this way

- **Two reactions and not one.** A malformed row is a mistake in one transaction, and the rest is sound. A broken ledger rule can also mean that the pipeline is broken, so a person has to look ([ADR-0011](../adr/0011-row-contracts-and-illegal-changes.md)).
- **C4 before the row contracts.** One transaction can hold a deleted line and a malformed row. If the contracts ran first, the delete would disappear into quarantine and nobody would hear of it.
- **C4 lists what is allowed.** With a list of forbidden changes, whatever nobody thought of would pass.
- **Strict parsing.** Pydantic normally turns `"500"` and `1.0` into integers. Then nobody would learn that the source sends wrong types.
- **Every check runs.** The set of failures is a diagnosis. I1 with I6 is a wrong entry in the source. S1 with S2 and nothing else is lost data ([ADR-0012](../adr/0012-the-audit-gate-and-the-quarantined-set.md)).
- **SQL files and not a framework.** Each rule can be read, tested and pasted into a shell.

## What breaks without it

| Without | What happens | Test |
| --- | --- | --- |
| C3 | A line points at an account that does not exist | `test_a_line_on_a_missing_account_is_quarantined_and_the_rest_is_published` |
| C4 | A delete in the source goes unnoticed | `test_an_illegal_change_blocks_before_anything_is_written` |
| I1 | An unbalanced entry is published | `test_an_unbalanced_entry_blocks_until_it_is_resolved` |
| I7 | Two wrong counters that cancel out are not seen | `test_i7_finds_two_transactions_whose_errors_cancel_out` |
| I8 | An entry that was applied twice passes I1 | `test_i8_fails_an_entry_applied_twice_which_i1_cannot_see` |
| S1 | A lost transaction is not noticed | `test_a_source_transaction_that_never_reached_bronze_blocks_the_run` |

`test_every_check_has_a_file_and_every_file_is_a_check` keeps the list and the folder the same.

## Questions an interviewer may ask

1. **Why check in the lake what the database enforces already?** Because the lake must not trust the way in between, nor a superuser who switched the triggers off. And two rules, that balances match the lines and that silver matches the source, are enforced nowhere in Postgres.
2. **If I1 passes, I6 passes. Why keep I6?** It is the trial balance, the sum that an accountant asks for. It does not depend on how lines are grouped into entries.
3. **Why are the sums 128-bit?** Each amount fits into 64 bits, but a sum of many may not. DuckDB calls the type `HUGEINT`. Tests use amounts that would overflow.
4. **What is the danger of `NOT IN` in SQL?** If the list has a NULL in it, the condition is never true. One malformed row in quarantine could then have switched I5 and S2 off. The view returns only known ids, and `test_a_quarantined_line_with_no_usable_account_does_not_switch_a_check_off` holds it to that.
5. **Does this scale?** The gate reads all of silver in every run. That is fine for a small ledger. A large one would need totals that are carried forward.
6. **Can the gate be wrong about good data?** It can be stricter than the source. The source allows any entry type in capitals, and the contract knows four. A new type goes to quarantine until the contract is changed.

## Look for yourself

What each run found. An empty list after a check means that it passed:

```powershell
uv run ledgerlake query "SELECT seq, state, check_results FROM ops.audit_runs ORDER BY seq DESC LIMIT 3"
```

The tests of the single checks need no container:

```powershell
uv run ledgerlake dev test -- tests/unit/test_audit_checks.py -v
```
