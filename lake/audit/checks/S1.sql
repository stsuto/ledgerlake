-- S1: the line count, and the debit and credit totals per currency, match the checkpoint, less what
-- is in quarantine. Returns the totals that differ.
--
-- A source transaction that never reached bronze leaves silver balanced and consistent in itself.
-- Only a comparison with the source shows that it is missing. The outer joins also fail a currency
-- that only one side has. A line's currency is its entry's, here and in the checkpoint.
--
-- A line in quarantine is in the source and must not be in silver, so its count and its amount are
-- taken off the checkpoint's. A deleted line is the other way round, and its direction is minus one.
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
), quarantined AS (
    SELECT 'lines' AS total, sum(direction) AS amount
      FROM quarantined_lines
    UNION ALL
    SELECT currency || ' debits', sum(direction * amount_minor) FILTER (WHERE side = 'DEBIT')
      FROM quarantined_lines WHERE currency IS NOT NULL GROUP BY currency
    UNION ALL
    SELECT currency || ' credits', sum(direction * amount_minor) FILTER (WHERE side = 'CREDIT')
      FROM quarantined_lines WHERE currency IS NOT NULL GROUP BY currency
)
-- A total that one side does not have is zero there. If every entry in USD is in quarantine, the
-- checkpoint has totals for USD and silver has none, and that is right.
SELECT total,
       silver.amount                   AS silver,
       source.amount                   AS checkpoint,
       coalesce(quarantined.amount, 0) AS quarantined
  FROM silver
  FULL JOIN source USING (total)
  FULL JOIN quarantined USING (total)
 WHERE coalesce(silver.amount, 0) <> coalesce(source.amount, 0) - coalesce(quarantined.amount, 0)
 ORDER BY total
