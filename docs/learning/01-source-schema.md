# 01: the source schema

## In short

The source is a double-entry ledger in Postgres: accounts, journal entries and journal lines. The database itself refuses an unbalanced entry and any change to the journal, so it is a source with rules that the lake can check against.

## What it does

- `journal_entries` has one row per business event, such as a capture or a payout.
- `journal_lines` has the amounts. Each line is a debit or a credit on one account, and an entry has at least two.
- `accounts` has one row per account, with a cached balance in `balance_minor`.
- `source_checkpoints` belongs to Ledgerlake. A run writes one row into it ([08](08-checkpoint.md)).

**Double entry** means that every entry's debits equal its credits. Money is never created; it moves from one account to another. Amounts are integers in **minor units**, such as cents, because a floating-point number cannot hold most decimal fractions exactly.

## How it works

The schema is a set of numbered SQL files in [source/schema/](../../source/schema/). [setup.py](../../source/schema/setup.py) decides which role runs which file and skips what exists.

**Balanced entries.** `ledger_check_entry_is_balanced` in [003_ledger.sql](../../source/schema/003_ledger.sql) counts an entry's lines, adds up both sides and compares currencies. It runs from two **deferred constraint triggers**. A trigger is a function that the database calls on a change; deferred means that it runs at commit. An entry is written as a header and then its lines, so it is always unbalanced for a moment. The trigger on the entries catches an entry without lines. The one on the lines catches a line that is added to an old entry.

**Append-only journal.** `ledger_reject_journal_change` raises an error on every update, delete or truncate of the two journal tables. A mistake is corrected with a new, reversing entry.

**Constraints.** Amounts are above zero. `business_key` is unique, so one business event is posted once. `reverses_entry_id` is unique, so an entry is reversed at most once. A merchant account's available balance cannot go below zero.

**Roles.** Each program connects as a role that may do only its own work: `ledger_owner` owns the tables, `ledger_app` is the seeder, `ledger_cdc` is Debezium, `ledger_run` is a run. Most grants are in [004_ledgerlake.sql](../../source/schema/004_ledgerlake.sql). The one that lets the seeder update the three counters, and nothing else, is in [003_ledger.sql](../../source/schema/003_ledger.sql).

**Full row images.** The same file sets `REPLICA IDENTITY FULL` on the four tables. This tells Postgres to write the whole old row to its log when a row is updated or deleted. The lake needs the old row to see which columns changed (check C4) and by how much a balance moved (check I7).

## Why it is built this way

- **A schema and no service.** The first plan had a ledger service in Python. The owner's other project, `payment-ledger-recon`, has a deeper one, so a second would be a weaker copy ([ADR-0002](../adr/0002-source-schema-from-payment-ledger-recon.md)). The tables are an adapted copy of that project's.
- **Rules in the database and not in the seeder.** They then hold for any SQL of an ordinary role, also for SQL that goes past the seeder.
- **Plain SQL files and no migration tool.** Nothing is ever migrated in place here, and a reader can see every rule ([ADR-0003](../adr/0003-source-setup-test-databases-and-tool-pins.md)).
- **One gap is left open on purpose.** Nothing in Postgres checks that `balance_minor` equals the lines. A balanced entry without its balance updates commits. The lake finds it, with checks I7 and S2.

## What breaks without it

| Without | What happens | Test |
| --- | --- | --- |
| The deferred trigger | An unbalanced entry commits | `test_an_unbalanced_entry_is_rejected_at_commit` |
| The trigger on lines | A later line unbalances an old entry | `test_a_line_added_later_that_unbalances_an_old_entry_is_rejected` |
| The append-only triggers | The owner or a superuser can edit history | `test_the_triggers_reject_a_journal_change_by_a_role_that_has_the_privilege` |
| The fixed `search_path` | A temporary table hides a broken entry from the check | `test_a_temporary_table_does_not_hide_a_broken_entry_from_the_check` |
| `REPLICA IDENTITY FULL` | Updates arrive without a complete old row | `test_captured_tables_send_full_row_images` |

The gap has a test too: `test_a_balanced_entry_without_its_counter_updates_is_accepted`.

The `search_path` case is worth knowing. The function names its tables without a schema, and Postgres looks in the session's temporary schema first. Any role may create a temporary `journal_lines` there. The verifier found this in milestone 1. The function now has `SET search_path = public, pg_temp`, which puts the temporary schema last.

## Questions an interviewer may ask

1. **Why is the balance check deferred to commit?** An entry is written row by row, so it is unbalanced until the last line is in. Only at commit is the question meaningful.
2. **Why both a missing grant and a trigger against updates?** The missing grant stops the seeder's role. The trigger stops roles that have the privilege anyway, such as the owner.
3. **Can anybody get past these rules?** Yes. A superuser can switch triggers off, and the owner can replace them. For those two the rules guard against mistakes. The fault injection uses exactly this, openly.
4. **Why cache the balance at all?** A writer must check a merchant's balance before a payout, and adding up all lines each time gets slower for ever. The price is a second copy of the truth that can be wrong, which is why the lake compares the two.
5. **Why does the project need Postgres 17 or later?** `ledger_run` must lock the ledger tables but must not be able to change them. The `MAINTAIN` privilege gives that, and it came with version 17.
6. **What is `NULLS NOT DISTINCT` for?** The platform's own accounts have no merchant, so `merchant_id` is NULL. SQL normally treats two NULLs as different, and there could be two `BANK_CASH` accounts in EUR.

## Look for yourself

Try to change history as a superuser. It needs at least one line in the journal:

```powershell
docker compose exec -T source-db psql -U postgres -d ledger -c "UPDATE journal_lines SET amount_minor = 1"
```

The error starts with `L2: table journal_lines is append-only`. The tests that try each rule are in [test_schema_rejects.py](../../tests/source/test_schema_rejects.py).
