-- I1: each entry's debits equal its credits, and every line is on an account in the entry's
-- currency. Returns the entries that break the rule.
--
-- Starts from the lines, with outer joins: a line whose entry or account is not in silver has no
-- currency to compare, and must fail here instead of dropping out of the join.
SELECT l.entry_id,
       coalesce(sum(l.amount_minor) FILTER (WHERE l.side = 'DEBIT'), 0)  AS debits,
       coalesce(sum(l.amount_minor) FILTER (WHERE l.side = 'CREDIT'), 0) AS credits,
       count(*) FILTER (WHERE a.currency IS DISTINCT FROM e.currency)    AS lines_in_another_currency
  FROM journal_lines l
  LEFT JOIN journal_entries e ON e.id = l.entry_id
  LEFT JOIN accounts a ON a.id = l.account_id
 GROUP BY l.entry_id
HAVING debits <> credits
    OR lines_in_another_currency > 0
    OR count(*) FILTER (WHERE e.id IS NULL OR a.id IS NULL) > 0
 ORDER BY l.entry_id
