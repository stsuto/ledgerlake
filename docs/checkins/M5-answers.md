# M5: the owner's answers to the check-in of milestone 5a

Date: 2027-01-02. The check-in is `M5.md`. The owner accepted it, with all four suggested answers. Milestone 5b starts when the owner asks for it, in a new session, from `M5b-handoff.md`.

| # | Question | Answer | Done |
| --- | --- | --- | --- |
| 1 | May `main` be pushed, so that CI runs on Linux | Yes | Pushed at `42a232a`. CI is [run 53292821627](https://github.com/stsuto/ledgerlake/actions/runs/53292821627) |
| 2 | What if the stack job in CI gets close to its limit of 45 minutes | Split it into two jobs, one for each of the two test stacks, and do not raise the limit | Nothing yet: it depends on the time that CI takes. What a split has to change is below |
| 3 | Update "Current state" in CLAUDE.md and the status in KICKOFF.md | Yes | Both updated |
| 4 | May 5b start | Yes, in a new session, from a handoff | `M5b-handoff.md` |

While the check-in was being written, the owner had decided one more thing: the criterion for two waiting transactions with one id is reworded, and the order in the run stays (spec 0.14).

**If the stack job is split,** more than `ci.yaml` changes. I did not say this when I suggested it:

- `SPEC.md` says that CI has three jobs, with a badge for each.
- Two tests of the verifier's hold CI to it, and only the verifier may change them: `test_m4_readme_and_notes.py` asks for exactly three jobs and three badges, and `test_m2_ci_jobs_cover_every_test.py` names the commands that the two test jobs run.
- Each test that uses a stack needs a marker for its stack, set in `tests/conftest.py` as `stack` is now.
