# Kickoff guide (for the owner)

How to start this project with Claude Code from this folder. The agents' rules are in `CLAUDE.md`; the spec is `SPEC.md`.

## What is in this folder

| File | Purpose |
| --- | --- |
| `SPEC.md` | The specification. Source of truth for everything that gets built. |
| `CLAUDE.md` | Standing rules every agent reads first. |
| `docs/review/agents/spec-reviewer.md` | The agent that reviews the spec before any code exists. Prompt 1 installs it into `.claude/agents/`. |
| `docs/review/known-issues.md` | Issues found after the spec was drafted, with options. The reviewer weighs in on each. |
| `docs/adr/README.md` | The format for decision records. |

**Status, 2027-01-02:** prompt 1 is done, and so is the first half of the old prompt 2. The spec was reviewed twice and is at version 0.3, the git repository exists and the verifier agent is installed. Prompt 2, the spike, is done as well (`docs/checkins/M0.md`), and the spec is at version 0.4. Milestone 1, source schema and seeder, is done too (`docs/checkins/M1.md`, answers in `M1-answers.md`), the spec is at version 0.5, and the repository is public on GitHub as `stsuto/ledgerlake`. Milestone 2, the walking skeleton, is done too (`docs/checkins/M2.md`, answers in `M2-answers.md`), and the spec is at version 0.7. Milestone 3a, checkpoint and recovery, is done too (`docs/checkins/M3a.md`, answers in `M3a-answers.md`), and the spec is at version 0.8. Milestone 3b, the audit gate, is done too (`docs/checkins/M3b.md`, answers in `M3b-answers.md`), and the spec was then at version 0.10. Milestone 4, demo and README, is done too (`docs/checkins/M4.md`, answers in `M4-answers.md`), and the spec is at version 0.12. With that the MVP is complete. Spec 0.13 split milestone 5 into 5a and 5b (review in `docs/checkins/M5-spec-review.md`, answers in `M5-spec-review-answers.md`). Milestone 5a, the other failures of the source and of capture, is done too (`docs/checkins/M5.md`, answers in `M5-answers.md`), and the spec is at version 0.14. Nothing of 5b is built. The next prompt is the one at the top of `docs/checkins/M5b-handoff.md`, for milestone 5b.

## Before you start

- Docker Desktop installed and running.
- git.
- `uv` (it installs the right Python by itself).

The review checks these and reports what is missing, so you only need to fix what it finds.

## Models

The spec was drafted by Fable and its two reviews were done by Opus, so each review came from a different model than the one that wrote the spec. Since 2026-12-28 the main session runs on Opus at high effort, and the spec reviewer and the verifier are both pinned to Fable at high effort in their definitions, for the same reason: whoever checks the work is not the model that built it.

## Prompt 1: review the spec

```
Read CLAUDE.md, SPEC.md and docs/review/known-issues.md. Copy docs/review/agents/spec-reviewer.md to .claude/agents/spec-reviewer.md. Then have an agent review the spec exactly as that definition describes: use the spec-reviewer agent if this session can see it; otherwise start a general-purpose agent on the model that definition names, at high effort and give it the full text of that file as its instructions. Write no code and change no other file. When docs/checkins/M0-spec-review.md is written, give me its verdict, its blockers and its questions for me, and stop.
```

## What to do with the review

1. Read the verdict and the blockers first.
2. Decide the known issues, above all issue 2 (overlap with `payment-ledger-recon`). That decision changes two sections of the spec and milestone 1.
3. Answer the numbered questions.
4. Tick or reject each item in the proposed-changes checklist.

A review that finds nothing is a warning sign. Ask the reviewer what it tried to break.

## Prompt 2: the spike

```
Do milestone 0, the spike, from SPEC.md: answer every open question with a running example, pin every version, and write ADR-0001. Run the verifier agent at the end and fix what it finds without editing its tests. Write docs/checkins/M0.md and stop.
```

## After that: one prompt per milestone

```
Check-in M<n> reviewed. <Any answers or corrections.>
Proceed with milestone <n+1> from SPEC.md, running independent tasks in separate worktrees. Run the verifier agent at the end and fix what it finds without editing its tests. Write docs/checkins/M<n+1>.md and stop.
```

## What to look at in each check-in

1. Shortcuts, known gaps and deviations first. This is where problems are admitted.
2. The verifier's findings.
3. One thing by hand. After the spike: run its example yourself. After milestone 2: insert a row in Postgres and query it in the published table. After milestone 3b: open an incident report and reproduce one failure with the query it gives.
4. The git diff of the test folders since the last check-in. Look for deleted or disabled tests.
