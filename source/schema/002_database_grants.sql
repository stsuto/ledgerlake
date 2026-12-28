-- Step 2 of 5. Runs once per database, as a superuser, connected to that database.
--
-- Privilege model, after V1__baseline_privileges.sql of payment-ledger-recon: the owner owns
-- every object; every other role gets only what the later files grant it by name. No role but
-- the owner can run DDL.

-- CREATE on the database is what CREATE PUBLICATION requires. The database is named by
-- current_database(), so that the file applies to any database name (each test has its own).
DO
$$
BEGIN
    EXECUTE format('GRANT CREATE ON DATABASE %I TO ledger_owner', current_database());
END;
$$;

GRANT CREATE, USAGE ON SCHEMA public TO ledger_owner;
GRANT USAGE ON SCHEMA public TO ledger_app, ledger_run, ledger_cdc;
