-- Baseline of the core schema. Runs as core_owner (the Flyway user).
--
-- Privilege model (ADR-0002):
--   core_owner  owns every object and runs migrations.
--   core_app    is the role the application connects with. It gets SELECT and INSERT on every
--               table by default and nothing else. A table that the application must UPDATE or
--               DELETE gets an explicit GRANT in the migration that creates it. Journal tables
--               never get one, which is half of invariant L2 (the other half is a trigger).
--               TRUNCATE is never granted. core_app has no CREATE on the schema, so it cannot
--               run DDL.
--
-- The roles themselves are created by docker/postgres/init/01-roles-and-databases.sh, which both
-- Docker Compose and the Testcontainers tests run.

GRANT USAGE ON SCHEMA public TO core_app;

ALTER DEFAULT PRIVILEGES FOR ROLE core_owner IN SCHEMA public
    GRANT SELECT, INSERT ON TABLES TO core_app;

ALTER DEFAULT PRIVILEGES FOR ROLE core_owner IN SCHEMA public
    GRANT USAGE, SELECT ON SEQUENCES TO core_app;
