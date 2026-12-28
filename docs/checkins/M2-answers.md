# M2: the owner's answers to the check-in

Date: 2026-12-28. The check-in is `M2.md`. The owner accepted all three suggested answers of its section 8. Milestone 3a starts when the owner asks for it.

| # | Question | Answer | Done |
| --- | --- | --- | --- |
| 1 | May tests write directly to lake tables that they created for themselves | Yes | One rule added to CLAUDE.md, under "Money and data" |
| 2 | Should `lake.query` become a command, `ledgerlake query` | Yes, in milestone 4 | One row in the command table, in spec 0.7. Until then the module `lake/query.py` stays as it is |
| 3 | Update "Current state" in CLAUDE.md and the status in KICKOFF.md | Yes | Both updated |

The new rule covers bronze and silver tables of a test's own lake (`LakeNames` with a suffix). The real tables keep their rules: only the bronze writer appends to `bronze.cdc_events`, and a silver `main` changes only through publish, `init` and `migrate`. Faults on the real pipeline still go in upstream.

No acceptance criterion changed.
