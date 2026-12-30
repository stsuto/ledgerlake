# M4: the owner's answers to the check-in

Date: 2026-12-30. The check-in is `M4.md`. The owner accepted it. With it the MVP, milestones 0 to 4, is complete. Milestone 5 starts when the owner asks for it.

| # | Question | Answer | Done |
| --- | --- | --- | --- |
| 1 | May `main` be pushed, so that CI runs on Linux | Yes, and the repair after the first run too | Pushed at `c7f901f`, which failed because of a test, and at `8e38a46`. All three jobs passed there, with all 1,124 tests ([run 52705882318](https://github.com/stsuto/ledgerlake/actions/runs/52705882318)) |
| 2 | What happens with the link to `payment-ledger-recon`, which is private | Remove the link and keep the sentence | In the README, and in spec 0.12, which asked for the link |
| 3 | Which licence | MIT | `LICENSE`. The copyright line has the GitHub name `stsuto` |
| 4 | Should the README say that an AI agent wrote the code | Yes | In the last section of the README |
| 5 | Update "Current state" in CLAUDE.md and the status in KICKOFF.md | Yes | Both updated |

No acceptance criterion changed. One test of the verifier's asked for the link; the verifier changed it itself, to match spec 0.12.
