# M3b: the owner's answers to the check-in

Date: 2026-12-29. The check-in is `M3b.md`. The owner accepted it, with all three suggested answers of its section 8. Milestone 4 starts when the owner asks for it.

| # | Question | Answer | Done |
| --- | --- | --- | --- |
| 1 | May `main` be pushed, so that CI runs on Linux | Yes | Pushed at `ffbe5a2`. All three jobs passed, with all 968 tests ([run 52496971579](https://github.com/stsuto/ledgerlake/actions/runs/52496971579)) |
| 2 | Should `resolve` show what a transaction holds and ask before it writes | Yes, at the start of milestone 4: without `--yes` it only shows the transaction | In spec 0.10, as a rule and as a criterion of milestone 4. Not built yet |
| 3 | Update "Current state" in CLAUDE.md and the status in KICKOFF.md | Yes | Both updated |

Until `--yes` is built, `resolve` writes at once. Check the id before you run it.

One acceptance criterion is new, for milestone 4: `resolve` writes nothing without `--yes`. It changes four tests that run the command without it: scenario 3, `test_missing_counters.py` and two in `test_cli.py`. The verifier's tests call the function behind the command and not the command itself, so they stay as they are if the option is handled in `lake/cli.py`.
