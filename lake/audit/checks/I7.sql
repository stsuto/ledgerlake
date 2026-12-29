-- I7: in each source transaction, the change of each account's balance_minor equals the signed sum
-- of that transaction's lines on the account. Returns the transactions and accounts that differ.
--
-- This finds a writer that posts an entry and forgets the counters, or moves a counter without an
-- entry. S2 finds it too, but only this check says which source transaction did it. It reads the
-- changes of one transaction and never a balance from before, so an old error is not reported
-- again, and two errors that cancel out are both found.
WITH counters AS (
    -- An account can be updated more than once in a transaction, so the steps are added up. A new
    -- account has no old image and starts from zero.
    SELECT source_tx_id,
           CAST(after ->> 'id' AS BIGINT) AS account_id,
           sum(CAST(after ->> 'balance_minor' AS HUGEINT)
               - coalesce(CAST(before ->> 'balance_minor' AS HUGEINT), 0)) AS balance_change
      FROM events
     WHERE source_table = 'accounts'
     GROUP BY source_tx_id, account_id
), new_lines AS (
    SELECT source_tx_id,
           CAST(after ->> 'account_id' AS BIGINT)   AS account_id,
           after ->> 'side'                         AS side,
           CAST(after ->> 'amount_minor' AS HUGEINT) AS amount_minor
      FROM events
     WHERE source_table = 'journal_lines'
), posted AS (
    -- On the account's normal side, as balance_minor is. An account that silver does not have has no
    -- normal side: all its lines then count as minus, never add up to zero, and so are returned.
    SELECT l.source_tx_id,
           l.account_id,
           sum(CASE WHEN l.side = a.normal_side THEN l.amount_minor ELSE -l.amount_minor END) AS from_lines
      FROM new_lines l
      LEFT JOIN accounts a ON a.id = l.account_id
     GROUP BY l.source_tx_id, l.account_id
)
-- The outer join keeps an account that has only lines, or only an update. The other side is then
-- zero.
SELECT source_tx_id,
       account_id,
       coalesce(counters.balance_change, 0) AS balance_change,
       coalesce(posted.from_lines, 0)       AS from_lines
  FROM counters
  FULL JOIN posted USING (source_tx_id, account_id)
 WHERE coalesce(counters.balance_change, 0) <> coalesce(posted.from_lines, 0)
 ORDER BY source_tx_id, account_id
