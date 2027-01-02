# 11: quarantine, `resolve` and incident reports

## In short

Quarantine is the place for source transactions that silver does not take. An incident report tells a person why a run was blocked, and `ledgerlake resolve` lets that person send the wrong transaction to quarantine, so that the next run can publish.

## What it does

There are two ways into quarantine:

- **By itself.** A row breaks its contract (C1 to C3). The run quarantines the whole source transaction and publishes the rest.
- **By a person's decision.** A check blocks the run. Every later run reads the same transaction and is blocked again, until somebody clears it with `resolve`.

Nothing is deleted. Bronze still has every event, and `quarantine.rejected_events` has the events that were left out, with the reason.

## How it works

**Quarantine.** `write_rejected` in [quarantine.py](../../lake/applier/quarantine.py) appends one row per event, with the run id, before the run writes silver. That decides nothing yet, because the run can still be blocked. Only the rows of `complete` runs count, and `complete_runs` in [run_records.py](../../lake/applier/run_records.py) says which those are.

**The incident report.** `write_report` in [incident.py](../../lake/audit/incident.py) writes a Markdown and a JSON file to `reports/incidents/`, before the `blocked` record. Three modules share the work:

- [findings.py](../../lake/audit/findings.py) finds the source transactions behind each offending row, and decides whether `resolve` can help;
- [reproduce.py](../../lake/audit/reproduce.py) builds a command that shows the offending rows again. It is the check's own SQL file with its inputs in front;
- [incident_text.py](../../lake/audit/incident_text.py) turns the JSON into text for a person.

**`resolve`.** `resolve` in [resolve.py](../../lake/applier/resolve.py) appends one row to `ops.resolutions`: the transaction id, the LSN of its END marker and the reason. It changes no silver table. The next run sets the transaction aside, writes it to quarantine and publishes the rest.

Without `--yes` the command only shows what the transaction holds: its events, business keys, amounts and balances. It writes nothing and says how to run it again with `--yes`. With `--yes` it writes. The command in the report comes without `--yes`, so a person sees the transaction first.

It refuses, with or without `--yes`:

- an id that is not waiting to be applied;
- an id that two waiting transactions have ([07](07-assembly.md));
- while a run is active, because it takes the same lock;
- while a publish is unfinished, because the transaction may be part of it.

### What `resolve` can clear

| Failed | Can it be cleared? |
| --- | --- |
| I1 to I7 | Yes, if this run brought the rows and I8 has passed |
| C4 | Mostly. Not a truncate, and not some changes to an entry that S1 could not explain afterwards |
| C5 | No. The schema has to be put back, or the contract changed |
| I8 | No, and then nothing else either. The pipeline applied a row twice |
| S1, S2 | Not by themselves. Alone they mean that the pipeline lost something |

## Why it is built this way

- **The whole source transaction and not one row.** An entry without one of its lines is unbalanced.
- **Written before the publish and counted after it.** If it were written afterwards, a crash in between would leave a gap in silver that nothing explains, and S1 would block every later run ([ADR-0014](../adr/0014-quarantine-and-resolve.md)).
- **`--yes` and not a question on the terminal.** A question needs someone at the keyboard and gets answered without reading. A resolution cannot be taken back.
- **The report runs the real check.** A shorter query written for the report would be a second version of the rule, and the two could drift apart ([ADR-0013](../adr/0013-incident-reports.md)).
- **The price is a degraded account.** Silver has only a part of the history of an account that a quarantined transaction touches. I5 and S2 skip it from then on. To clear that, silver would have to be rebuilt from bronze, which is not built.

## What breaks without it

| Without | What happens | Test |
| --- | --- | --- |
| Counting only complete runs | S1 takes the same lines off twice | `test_a_blocked_run_does_not_count_what_it_quarantined` |
| The LSN next to the id | A later transaction with the same id is quarantined | `test_a_later_transaction_with_the_same_id_is_not_resolved` |
| Looking for the END marker, and not only for the id | It shows the changes of an older transaction with the same id too | `test_resolve_and_the_report_show_the_newer_transaction_only` |
| The lock | A run publishes what a person is clearing | `test_resolve_refuses_while_the_cursor_can_move` |
| `--yes` | A mistyped id quarantines a sound transaction | `test_looking_at_a_transaction_writes_nothing_and_refuses_what_resolve_refuses` |
| Looking for an unknown id | A resolution waits for some future transaction | `test_resolve_refuses_an_id_that_is_not_waiting` |

The whole story, from the fault to the run that publishes again, is scenario 3: `test_an_unbalanced_entry_blocks_until_it_is_resolved`.

**Quarantine works in both directions.** In scenario 9 a journal line is deleted in the source: `test_a_deleted_line_blocks_until_the_delete_is_resolved`. What goes to quarantine is the delete. Silver keeps the line, so from then on it has one line *more* than Postgres, and S1 expects exactly that. The entry itself is sound and stays published. Only the account of the deleted line is degraded.

## Questions an interviewer may ask

1. **After a quarantine, silver and the source differ for ever. How can you still find a real loss?** The run knows exactly which rows it left out. S1 takes their count and amounts off the checkpoint, so one cent of difference is still an error.
2. **Why does `resolve` not write to quarantine itself?** Then two programs could change what S1 expects. `resolve` records a decision, and only a run acts on it.
3. **Why can I8 never be resolved?** Postgres enforces its primary keys, so it does not hold the row twice. The fault is in the pipeline. To quarantine a sound transaction would hide it.
4. **What happens to an entry that refers to a quarantined one?** It fails C3 and is quarantined too. If the opening of an account is in quarantine, every later entry on that account follows.
5. **Can you undo a `resolve`?** No. There is no command for it, neither before nor after the next run.
6. **The branches are dropped at the next run. Does the query in an old report still work?** Yes. It reads snapshots by id, and dropping a branch removes only a name. Expiring snapshots would end that, and nothing does it yet.

## Look for yourself

Break an entry, and let two runs show the difference between blocked and published. Take the id from the report:

```powershell
uv run ledgerlake dev fault unbalanced
uv run ledgerlake run
uv run ledgerlake resolve --source-tx <id> --reason "injected by hand"
uv run ledgerlake resolve --source-tx <id> --reason "injected by hand" --yes
uv run ledgerlake run
```

Then look at what is in quarantine, and why:

```powershell
uv run ledgerlake query "SELECT DISTINCT left(run_id, 8) AS run, source_tx_id, rejected_by, reason FROM quarantine.rejected_events"
```
