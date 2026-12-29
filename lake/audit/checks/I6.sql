-- I6: the trial balance. Across the whole ledger, debits equal credits in each currency. Returns
-- the currencies where they do not.
--
-- If I1 passes, this one passes too. It is the sum that an accountant asks for, and it does not
-- depend on how lines are grouped into entries. A line's currency is its entry's. The outer join
-- keeps a line whose entry is not in silver: it has no currency, belongs to no trial balance, and
-- must fail here instead of dropping out.
SELECT e.currency,
       coalesce(sum(l.amount_minor) FILTER (WHERE l.side = 'DEBIT'), 0)  AS debits,
       coalesce(sum(l.amount_minor) FILTER (WHERE l.side = 'CREDIT'), 0) AS credits
  FROM journal_lines l
  LEFT JOIN journal_entries e ON e.id = l.entry_id
 GROUP BY e.currency
HAVING debits <> credits
    OR e.currency IS NULL
 ORDER BY e.currency
