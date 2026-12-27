# Snapshot of the `payment-ledger-recon` core migrations

Copied by the owner on 2026-12-27 from `core/src/main/resources/db/migration/` of `payment-ledger-recon`, at commit `e9be5fc` (`main` and `origin/main` on that date).

This folder is reference material. Nothing here is executed. Ledgerlake's own source schema is written in milestone 1 from `V3__ledger.sql`, with the differences listed in `SPEC.md`, "Source contract", and the reasons in `docs/adr/0002-source-schema-from-payment-ledger-recon.md`.

| File | Used by Ledgerlake | Note |
| --- | --- | --- |
| `V1__baseline_privileges.sql` | As a model | The privilege scheme: the application role gets `SELECT` and `INSERT` by default and nothing else |
| `V3__ledger.sql` | Yes | `accounts`, `journal_entries`, `journal_lines`, the append-only triggers and the balanced-entry triggers |
| `V2__merchants.sql` | No | Kept to show that nothing outside `V3` touches the ledger tables |
| `V4__idempotency_keys.sql` | No | Same |
| `V5__payouts.sql` | No | Same |

State of the other project when the copy was taken, as reported by its own session:

- Its milestone 1 verification was still running. A schema defect found there would arrive as a new migration (`V6` or later), not as a change to `V3`.
- Its spec plans no change to the structure of the three ledger tables.

Ledgerlake does not follow later changes to that project. If the two are ever connected (see `SPEC.md`, "Out of scope for the MVP"), the schemas are compared again at that point.
