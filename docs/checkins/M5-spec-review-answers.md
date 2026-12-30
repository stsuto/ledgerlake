# M5: the owner's answers on spec 0.13

Date: 2026-12-30. The proposal is `SPEC.md` 0.13, its review is `M5-spec-review.md`. The owner approved the spec with all eight suggested answers, and asked that nothing is built yet: a later session builds, from `M5-handoff.md`.

| # | Question | Answer | Where |
| --- | --- | --- | --- |
| 1 | Split the milestone into 5a and 5b, in that order | Yes, with a check-in each | "Milestones and acceptance criteria" |
| 2 | Leave snapshot expiry and compaction out for good | Yes. The README will say that the lake grows until `dev down` | "Out of scope for the MVP", "Known limits the README states" |
| 3 | Should `status` exit with 1 when the newest run is blocked and the data is still fresh | No. It names the blocked run, and the exit code says only the age | "Watching the lake" |
| 4 | Keep the row-count warning | Yes. It is the first part to drop if 5b grows | "Watching the lake" |
| 5 | If the source has the declared column and silver does not, should the run say so and go on | Yes. Lines published before `migrate` keep NULL there for good | Run step 7, "`ledgerlake migrate`" |
| 6 | Is a demo of about four minutes acceptable | Yes, up to five. Above that the owner decides what to leave out. The GIF stays with scenarios 3 and 5 | "Failure scenarios the demo must show" |
| 7 | Put the two standing instructions for the verifier into its definition | Yes | `.claude/agents/verifier.md`, "Rules" |
| 8 | Merge into local `main`, and update CLAUDE.md and KICKOFF.md | Yes. Every push still needs the owner's yes | |

Of the review, everything was applied but one part of F36, a switch in the bronze writer for scenario 6. The writer takes a list of topics already, and the spec gives the order in which that is safe.
