-- C5: the source schema matches the contract, or differs only by new nullable columns. Returns
-- the columns that are missing, changed, or new and not nullable.
--
-- Runs in Postgres, not in DuckDB. The parameter is the contract: table, column, and definition,
-- such as 'bigint NOT NULL'. information_schema.columns shows a role only the columns it has a
-- privilege on, so a missing grant is reported as a missing column.
WITH contract AS (
    SELECT t.key AS table_name, c.key AS column_name, c.value AS definition
      FROM jsonb_each(%(contract)s) AS t
     CROSS JOIN jsonb_each_text(t.value) AS c
), source AS (
    SELECT table_name::text, column_name::text, is_nullable,
           data_type || CASE is_nullable WHEN 'NO' THEN ' NOT NULL' ELSE '' END AS definition
      FROM information_schema.columns
     WHERE table_schema = 'public' AND table_name::text IN (SELECT table_name FROM contract)
)
SELECT table_name, column_name, contract.definition AS expected, source.definition AS found
  FROM contract
  FULL JOIN source USING (table_name, column_name)
 WHERE CASE WHEN contract.definition IS NULL THEN source.is_nullable = 'NO'
            ELSE source.definition IS DISTINCT FROM contract.definition
       END
 ORDER BY table_name, column_name
