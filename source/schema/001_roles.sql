-- Step 1 of 5. Runs once per Postgres cluster, as a superuser.
--
-- The four roles of SPEC.md, "Source contract". They are created without passwords: a role
-- with no password cannot log in over the network. The setup code sets the passwords from the
-- environment afterwards, so that no secret is written in a SQL file.

-- Owns every object, applies the schema and creates the publication.
CREATE ROLE ledger_owner LOGIN;

-- The seeder. SELECT and INSERT, and UPDATE on the three counters of accounts.
CREATE ROLE ledger_app LOGIN;

-- `ledgerlake run`. Reads the source, takes the checkpoint's locks, inserts checkpoints.
CREATE ROLE ledger_run LOGIN;

-- Debezium. REPLICATION is what lets it create and read a logical replication slot.
CREATE ROLE ledger_cdc LOGIN REPLICATION;
