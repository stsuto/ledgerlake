# ADR-0011: row contracts, and changes that must not happen

Date: 2026-12-29. Status: accepted for milestone 3b; the owner reviews it with the M3b check-in.

## 1. Context

Until now one malformed row stopped every run for good: `silver_rows` raised an error, and nothing could move the row out of the way. The spec wants two different answers. A row that is wrong (C1 to C3) sends its source transaction to quarantine, and the rest is published. A change that must never happen (C4), such as a delete, blocks the run. The spec leaves open how the contracts are written, what C3 counts as "existing" in detail, and how C4 treats a column it has never seen.

## 2. Options

**How strict the contracts parse**

- **A. Pydantic's default, lax mode.** It converts: `"500"`, `1.0` and `True` become integers. A wrong type would be repaired without a word.
- **B. Strict mode.** A value has the right type or the row fails.

**What the contract gives back**

- **A. Only a verdict.** `silver_rows` would keep its own code for types, a second definition that can drift from the first.
- **B. The row, with the types that silver stores.** One definition for both.

**When C4 runs**

- **A. After C1 to C3, on what they accepted.**
- **B. Before them, on everything that a person has not resolved.**

**What C4 is written as**

- **A. A list of forbidden changes.** What nobody thought of passes.
- **B. A list of allowed changes.** What nobody thought of blocks the run.

## 3. Decision

**B, B, B and B.**

- `lake/applier/contracts.py` has one model per captured table and `parse(source_table, image)`. It raises `ContractBroken` with the check and a reason that names every wrong column. A row with a C1 mistake and a C2 mistake is C1.
- Times have a small function of their own. Pydantic's datetime type reads text made of digits, such as `"1798453463"`, as seconds since 1970. The function takes ISO text with a zone and nothing else.
- Integers have the bounds of their Postgres column. PyArrow raises an error for a larger number, and one row would then end the run without a record.
- Ids and JSON columns are checked and then kept as the text that arrived, because silver stores text.
- `lake/applier/validate.py` has `validate(transactions, published_entries, published_accounts)`. It is a pure function. It goes through the transactions in commit order and keeps two sets of ids, of entries and of accounts. A transaction adds its ids only when it is accepted.
- Only an insert makes an account exist. If the insert is in quarantine, a later update of the account does not repair that, and a line on the account still fails C3.
- The old image of an account update is parsed too, because I7 subtracts it from the new one.
- `lake/audit/checks/C4.sql` allows an insert, and an update of `accounts` in which only the three counters differ. It takes the column names from the two images, so it also compares a column that is new in the source.

**Why C4 runs first.** One source transaction can hold a deleted line and a malformed row. If C1 to C3 ran first, the malformed row would send the whole transaction to quarantine, and the delete with it. The run would then publish, S1 would subtract the deleted line as part of the quarantined set, and nobody would be told that the journal lost a line. Quarantine is for data that is wrong. A delete in an append-only journal means that somebody got past the rules of the source. `validate` raises `UnsupportedChange` if it ever meets such a change, and does not put it in quarantine.

`silver_rows` still raises `UnsupportedChange` as well. After the checks that should never happen. It is the last look before silver is written.

## 4. Consequences

- One bad row costs its own source transaction and those that refer to it, and no others.
- One rejected account can cost a lot: every later transaction with a line on that account is rejected as well.
- A new entry type or currency in the source sends its transactions to quarantine until the contract knows it. The database itself allows any entry type in capitals.
- Harder: a new nullable column on `accounts` passes C5, but an update that fills it blocks the run on C4. The spec says that only the three counters ever change.
- An update that touches an account whose insert was rejected, and has no lines, is accepted. It refers to nothing, so C3 has no question to ask. Silver then gets the account from the update. The seeder never writes such a transaction.
- JSON columns are read with Pydantic's parser, which stops at about 200 nested levels and at numbers of about 4300 digits. Postgres allows both, and such a row would be quarantined.
- `validate` keeps the ids of all of silver's entries and accounts in memory. The first version copied both sets for each transaction; it now adds the ids in place.

## 5. How to break it

Each of these was tried, and the named test failed. The tests are in `tests/unit/`.

| Change | Test that fails |
| --- | --- |
| Parse in lax mode | `test_contracts.py`: `test_an_integer_column_takes_integers_only`, `test_an_amount_that_is_not_a_positive_integer_is_c2` |
| No bounds on integers, or those of `bigint` for `line_no` | `test_contracts.py`: `test_an_integer_must_fit_its_column` |
| Use Pydantic's own time type, not strict | `test_contracts.py`: `test_a_time_must_be_iso_text_with_a_zone` |
| Accept a time without a zone | the same test |
| Do not check ids, or JSON text | `test_contracts.py`: `test_a_uuid_must_be_one`, `test_a_json_column_holds_json_text` |
| Accept an amount of zero | `test_contracts.py`: `test_an_amount_that_is_not_a_positive_integer_is_c2` |
| Call a missing `side` C2, or give `merchant_id` a default | `test_contracts.py`: `test_a_missing_column_is_c1` |
| Refuse columns that the contract does not know | `test_contracts.py`: `test_a_column_that_is_new_in_the_source_is_left_out` |
| Do not parse the old image | `test_validate.py`: `test_both_images_of_an_account_update_are_parsed` |
| Let the rows of a rejected transaction count as existing | `test_validate.py`: `test_a_reversal_of_a_quarantined_entry_is_quarantined_and_so_on_down_the_chain` |
| Let an update make an account exist | `test_validate.py`: `test_an_update_does_not_make_an_account_exist` |
| Do not count the transaction's own rows | `test_validate.py`: `test_inside_one_transaction_the_order_does_not_matter` |
| Do not ask whether an entry reverses itself, or whether a `REVERSAL` names an entry | `test_validate.py`: `test_a_reversal_without_a_real_entry_is_c3` |
| Do not look for the line's entry, or for its account | `test_validate.py`: `test_a_line_on_something_that_does_not_exist_is_c3` |
| Let `validate` pass over an illegal change | `test_validate.py`: `test_an_illegal_change_is_neither_accepted_nor_quarantined` |
| Build silver rows without the contract | `test_silver_rows.py`: `test_an_amount_that_is_not_an_integer_is_refused` |
| C4: compare with `<>` | `test_changes_check.py`: `test_an_update_of_any_other_column_is_named`, case `merchant_id` among others |
| C4: compare a fixed list of columns | `test_changes_check.py`: `test_a_column_that_is_new_in_the_source_counts_like_the_others` |
| C4: take the columns from the new image only | `test_changes_check.py`: `test_a_column_that_is_missing_from_the_new_image_counts_as_changed` |
| C4: do not ask for the old image | `test_changes_check.py`: `test_an_account_update_needs_both_images` |
| C4: list what is forbidden, not what is allowed | `test_changes_check.py`: `test_any_other_operation_is_named` |

## 6. Interview questions

1. **Why does a bad row go to quarantine and a delete block the run?** A bad row is a mistake in one transaction, and the ledger is sound without it. A delete in an append-only journal means that the rules of the source were broken, and a person has to know before anything is published.
2. **Why is the whole source transaction rejected and not the row?** An entry and its lines are one transaction. Without one of its lines the entry is not balanced.
3. **Why is a reversal of a quarantined entry quarantined too?** The entry it reverses is not in silver. Applied alone, the reversal would undo something that never happened there.
4. **Why strict mode?** Without it an amount of `"500"` or `1.0` would be converted, and nobody would learn that the source sends the wrong type.
5. **How does C4 notice that `REPLICA IDENTITY FULL` was lost?** Postgres then sends no old image with an account update. Nothing says what changed, so the update fails.
