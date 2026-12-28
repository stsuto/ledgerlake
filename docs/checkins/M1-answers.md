# M1: the owner's answers to the check-in

Date: 2026-12-28. The check-in is `M1.md`. The owner ran its "Try it yourself" and saw what it describes, and accepted all five suggested answers of its section 8.

| # | Question | Answer | Done |
| --- | --- | --- | --- |
| 1 | Should the spec say who the balance rule holds for | Yes: every role that cannot change the schema | In spec 0.5, "Source contract". See below |
| 2 | Is the wait in `tests/source/concurrency.py` acceptable under the no-sleep rule | Yes, and CLAUDE.md says so | One sentence added to the rule in CLAUDE.md |
| 3 | Carry the `search_path` fix to `payment-ledger-recon` | Yes, as a new migration there | Not done in this repository. See below |
| 4 | Is 2.9 % with a minimum of one minor unit fine as the capture fee | Yes | Nothing to do |
| 5 | Update "Current state" in CLAUDE.md and the status in KICKOFF.md | Yes | Both updated |

## What spec 0.5 changed

- "Source contract": the database enforces its rules for every role that cannot change the schema. The owner and a superuser can defeat any trigger; the two routes the verifier showed (a child table of `journal_lines`, and replacing the check function) are named.
- The fixed `search_path` on the balance check was already added in milestone 1 (`ba00dd5`). The version number is raised now for both changes.

No acceptance criterion changed. The comment at the top of `source/schema/003_ledger.sql` carries the same wording.

## The fix for `payment-ledger-recon`

That repository's `V3__ledger.sql` has the gap our copy had: `ledger_check_entry_is_balanced()` names its tables without a schema and has no fixed `search_path`, so a session with a temporary `journal_lines` can commit an unbalanced entry as the application role. The fix is one line on the function, `SET search_path = public, pg_temp`, delivered there as a new migration, with a test that fails without it. `tests/verification/test_m1_balance_check_bypass.py` here shows the attack.

It is that project's change, made in a session of its own under that project's rules. Ledgerlake still does not follow that project: `docs/review/recon-schema/` stays the snapshot of `e9be5fc`.
