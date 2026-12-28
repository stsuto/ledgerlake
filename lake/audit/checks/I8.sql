-- I8: primary keys are unique in every silver table. Returns the repeated keys.
--
-- Iceberg does not enforce a key. A balanced entry that was applied twice is still balanced, so
-- no check on the amounts would notice it.
SELECT 'accounts' AS silver_table, CAST(id AS VARCHAR) AS id, count(*) AS copies
  FROM accounts GROUP BY id HAVING count(*) > 1
UNION ALL
SELECT 'journal_entries', id, count(*)
  FROM journal_entries GROUP BY id HAVING count(*) > 1
UNION ALL
SELECT 'journal_lines', CAST(id AS VARCHAR), count(*)
  FROM journal_lines GROUP BY id HAVING count(*) > 1
 ORDER BY silver_table, id
