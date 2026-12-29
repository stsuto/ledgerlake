# ADR-0012: the audit gate and the quarantined set

Date: 2026-12-29. Status: accepted for milestone 3b; the owner reviews it with the M3b check-in.

## 1. Context

Milestone 3b adds the ledger invariants I2 to I7. It also adds quarantine: some source transactions are in Postgres and never reach silver. From then on silver differs from the source on purpose, and the checks have to tell that difference from an error. The spec says what each check demands. This record says how the checks get there. Which runs' quarantine counts, and how it is stored, is in ADR-0014.

## 2. Options

**What the check of the counters (I7) looks at**

- **A. History.** Each account's balance from all its lines equals its cached `balance_minor`. One wrong transaction makes every later run fail, two errors that cancel out are not seen, and the check does not say which transaction is wrong. S2 compares this already.
- **B. One source transaction at a time.** The change of the balance in that transaction equals that transaction's lines on the account.

**What happens after the first check that fails**

- **A. Stop.** Faster, and the incident report shows one symptom.
- **B. Run all of them.** The set of failed checks says what kind of fault it is.

**How the quarantine enters the comparison with the source**

- **A. Skip S1 and S2 while anything is in quarantine.** One rejected row would switch off, for good, the only checks that notice lost data.
- **B. Allow a difference as large as the quarantine.** An error of the same size would pass.
- **C. Take the exact net effect of the quarantined lines off the checkpoint, and skip only the accounts that they touch.**

## 3. Decision

**B, B and C.**

- **I1 to I6 and I8 read whole silver tables.** Their rules are about the whole ledger. A business key can be repeated, or an entry reversed a second time, long after the first entry was published. A check that saw only the run's rows would miss that.
- **I7 reads the run's change events.** It adds up `after` minus `before` of each account event, and compares the sum with the transaction's lines. An account with lines and no update counts as a change of zero, and so does the other way round. The one thing it takes from silver is the account's normal side, which never changes.
- **Every check runs, also after a failure.** An unbalanced entry in the source fails I1 and I6 and passes I7, S1 and S2: the data is wrong and the pipeline is right. A balanced entry without its counter updates fails I7 and S2. A lost transaction fails S1 and S2 and no I check, and `resolve` cannot help. With only the first failure, these three would be hard to tell apart.
- **`quarantined_lines` is the effect of the quarantine on the journal**: plus one for each new row image, minus one for each old one. An inserted line counts once, a deleted one takes one away, and a changed one does both. S1 expects silver to equal the checkpoint less the sum of these. Its offending rows show all three numbers.
- **A quarantined line takes its currency from its entry**, in silver or in quarantine. If the entry is in neither, the line counts as a line and in no total. The checkpoint's own query treats such a line in the same way.
- **`degraded_accounts` is every account that the quarantine touches**, through a line or through its own row, by its old image or its new one. I5 and S2 skip these accounts and no others.
- **A total that one side does not have is zero.** If every entry in USD is in quarantine, the checkpoint has totals for USD, silver has none, and that is right.
- Sums are 128-bit integers, as in ADR-0009.

## 4. Consequences

- One unbalanced entry makes I6 fail together with I1. I6 finds nothing that I1 misses. It stays because it is the sum that an accountant asks for, and because it does not depend on how lines are grouped into entries.
- An entry that was applied twice fails I3 as well as I8, because its business key is there twice. A reversal that was applied twice also fails I4. A report with I8 in it is therefore about the pipeline, whatever else failed, and offers `resolve` for none of it (ADR-0013).
- **What a degraded account costs.** Nobody compares its balance with the source again, and an overdrawn merchant is not noticed. Its lines in silver no longer add up to its balance. S1 still covers its lines, because the totals include every account, and I7 still covers each new transaction on it. It stays degraded until silver is rebuilt from bronze, which the MVP cannot do.
- One rejected transaction on a platform account, such as `BANK_CASH`, takes the busiest account of its currency out of S2. That is why the fault injection uses merchants of its own.
- S1 cannot explain a journal entry that was changed or deleted in the source while its lines stayed. Tried: entry b changed from EUR to USD, or deleted without its lines. The checkpoint then has other totals, no line has changed, and S1 fails although the transaction is in quarantine. The source's triggers forbid both, so it takes a superuser who switches them off. The run is blocked, which is the safe side, and `resolve` does not help.
- The checks read all of silver and all of the quarantine in every run. That is fine at this size.

## 5. How to break it

Each of these was tried, and the named tests failed. `test_audit_checks.py` and `test_quarantine_accounting.py` are in `tests/unit/`; the second one has the tests on S1 with a quarantine, on S2 with skipped accounts, and on degraded accounts.

| Change | Test that fails |
| --- | --- |
| Stop at the first check that fails | 23 tests, among them `test_a_balanced_entry_without_its_counter_updates_fails_i7_and_s2_only` |
| I2: inner join | `test_i2_names_an_entry_with_one_line_and_one_with_none` |
| I2: count joined rows and not distinct lines | `test_i2_does_not_count_one_line_twice` |
| I3: group by the id too | `test_i3_names_a_business_key_that_two_entries_share` |
| I4: keep the entries that reverse nothing | `test_sound_rows_pass_every_check` |
| I5: demand more than zero | `test_i5_names_a_merchant_account_that_is_overdrawn`, the two cases with exactly zero available |
| I5: ignore the hold | the same test, case 30 held and 71 taken |
| I5: use the cached balance | the same test, both overdrawn cases |
| I5: check platform accounts too | `test_i5_lets_a_platform_account_go_below_zero` |
| I5: do not skip degraded accounts | `test_i5_skips_a_degraded_account_and_no_other` |
| I6: one sum over all currencies | `test_i6_does_not_let_two_currencies_make_up_for_each_other` |
| I6: inner join, or accept a line without a currency | `test_i6_fails_lines_whose_entry_is_missing_although_they_balance` |
| I7: add up over all the transactions of the run | `test_i7_finds_two_transactions_whose_errors_cancel_out` |
| I7: use the balance after, without the one before | `test_i7_does_not_look_at_history` |
| I7: use one update per account | `test_i7_adds_up_two_updates_of_one_account` |
| I7: do not start a new account from zero | `test_i7_counts_a_new_account_from_zero` |
| I7: start from the account updates only | `test_i7_fails_lines_without_an_account_update` |
| I7: start from the lines only | `test_i7_fails_an_account_update_without_lines` |
| I7: ignore the normal side | `test_the_whole_recording_passes_every_check` |
| I7: inner join with the accounts | `test_i7_fails_a_line_on_an_account_that_silver_does_not_have` |
| S1: ignore the quarantine | `test_every_check_passes_when_the_quarantine_explains_the_difference` |
| S1: count a deleted line as an inserted one | `test_s1_a_deleted_line_is_still_in_silver_and_not_in_the_source` |
| S1: treat a missing total as different from zero, or leave out a total that only the quarantine has | `test_s1_a_currency_that_only_the_quarantine_has` |
| `quarantined_lines`: ignore the old image | `test_s1_a_changed_line_counts_as_its_old_image_deleted_and_its_new_one_inserted` |
| `quarantined_lines`: look for the entry in quarantine only | `test_s1_a_deleted_line_is_still_in_silver_and_not_in_the_source` |
| `quarantined_lines`: look for the entry in silver only | `test_every_check_passes_when_the_quarantine_explains_the_difference` |
| `quarantined_lines`: more than one row per entry | `test_s1_an_entry_that_is_known_twice_does_not_multiply_its_lines` |
| `quarantined_lines`: drop a line without an entry | `test_s1_a_line_without_an_entry_counts_as_a_line_and_in_no_total` |
| S2: skip a degraded account also when silver does not have it at all | `test_s2_finds_an_account_whose_opening_was_lost_although_the_quarantine_touches_it` |
| S2: do not skip degraded accounts | `test_s2_skips_an_account_whose_opening_is_in_quarantine` |
| S2: take the id to skip from one side of the join | `test_s2_still_checks_every_account_that_is_not_degraded`, case `missing in silver` or `missing in the source` |
| `degraded_accounts`: accept any id | `test_an_account_that_exists_nowhere_is_not_degraded`, `test_a_quarantined_line_with_no_usable_account_does_not_switch_a_check_off` |
| `degraded_accounts`: only ids that silver has | `test_s2_skips_an_account_whose_opening_is_in_quarantine` |
| `degraded_accounts`: only ids that the checkpoint has | `test_s2_skips_an_account_whose_deletion_is_in_quarantine` |
| `degraded_accounts`: only through lines, or only the new image | `test_the_accounts_that_a_quarantined_change_touches_are_degraded` |

## 6. Interview questions

1. **Why does I7 not simply compare the balance with all the lines?** Then one bad transaction would make every later run fail, also after a person has cleared it. I7 looks at one transaction, so it names the one to resolve and says nothing about the others.
2. **Why does the unbalanced entry pass S1 and S2?** Those checks ask if silver holds what the source holds, and it does. That the source is wrong is what I1 and I6 say.
3. **How can a comparison with the source still be exact when rows are left out?** The run knows exactly which rows it left out. It takes their count and amounts off the checkpoint, so a difference of one cent is still an error.
4. **What do you lose when a transaction is quarantined?** The balance check for the accounts it touches, for good. Totals and later transactions are still checked.
5. **Can a malformed row in quarantine switch a check off?** It could, with `NOT IN` and a NULL. A list with a NULL in it makes `NOT IN` never true, and the check would skip every account. The view only returns ids that silver or the source has, and a test holds it to that.
