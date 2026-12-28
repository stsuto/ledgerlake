-- S1: the line count, and the debit and credit totals per currency, match the checkpoint. Returns
-- the totals that differ.
--
-- A source transaction that never reached bronze leaves silver balanced and consistent in itself.
-- Only a comparison with the source shows that it is missing. The outer join also fails a currency
-- that only one side has. A line's currency is its entry's, here and in the checkpoint.
WITH silver AS (
    SELECT 'lines' AS total, CAST(count(*) AS HUGEINT) AS amount
      FROM journal_lines
    UNION ALL
    SELECT e.currency || ' debits', coalesce(sum(l.amount_minor) FILTER (WHERE l.side = 'DEBIT'), 0)
      FROM journal_lines l JOIN journal_entries e ON e.id = l.entry_id
     GROUP BY e.currency
    UNION ALL
    SELECT e.currency || ' credits', coalesce(sum(l.amount_minor) FILTER (WHERE l.side = 'CREDIT'), 0)
      FROM journal_lines l JOIN journal_entries e ON e.id = l.entry_id
     GROUP BY e.currency
), source AS (
    SELECT total, CAST(amount AS HUGEINT) AS amount FROM checkpoint_totals
)
SELECT total, silver.amount AS silver, source.amount AS checkpoint
  FROM silver
  FULL JOIN source USING (total)
 WHERE silver.amount IS DISTINCT FROM source.amount
 ORDER BY total
