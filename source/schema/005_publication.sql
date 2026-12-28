-- Step 5 of 5. Runs as ledger_owner.
--
-- The publication names the four captured tables. Debezium is told never to create one
-- (publication.autocreate.mode=disabled), so a wrong name stops the connector instead of
-- publishing every table.
CREATE PUBLICATION ledgerlake FOR TABLE accounts, journal_entries, journal_lines, source_checkpoints;
