-- C4: no delete or truncate on a captured table, no update on a journal table, and an account
-- update has both images and changes only the three counters. Returns the changes that break it.
--
-- It lists what is allowed and returns everything else, so an operation that nobody thought of
-- fails. The columns of an account come from the images and not from a list, so a column that is
-- new in the source is compared too.
WITH changes AS (
    -- As a map, a column is found by its plain name. The JSON operators would read a name that
    -- starts with '/' or '$' as a path and find nothing. In the map, a JSON null is NULL.
    SELECT *,
           CAST(CAST(before AS JSON) AS MAP(VARCHAR, JSON)) AS old,
           CAST(CAST(after AS JSON) AS MAP(VARCHAR, JSON))  AS new
      FROM events
     WHERE op <> 'c'
), compared AS (
    -- IS DISTINCT FROM: with <>, a column that goes from NULL to a value would not count as changed.
    SELECT *,
           list_filter(
               list_sort(list_distinct(list_concat(map_keys(old), map_keys(new)))),
               lambda name: name NOT IN ('balance_minor', 'held_minor', 'version')
                        AND old[name] IS DISTINCT FROM new[name]
           ) AS changed
      FROM changes
), judged AS (
    SELECT source_tx_id, source_table, op, lsn, key,
           CASE WHEN source_table <> 'accounts' OR op <> 'u'
                THEN 'op ' || op || ' is not allowed on ' || source_table
                -- Postgres sends no old image when REPLICA IDENTITY FULL is lost. Then nothing says
                -- what the update changed.
                WHEN before IS NULL THEN 'no before image'
                WHEN after IS NULL THEN 'no after image'
                WHEN len(changed) > 0 THEN 'changed ' || array_to_string(changed, ', ')
           END AS problem
      FROM compared
)
SELECT source_tx_id, source_table, op, lsn, key, problem
  FROM judged
 WHERE problem IS NOT NULL
 ORDER BY lsn, source_table, key
