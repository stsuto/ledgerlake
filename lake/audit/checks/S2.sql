-- S2: for each account, the balance computed from its lines and the cached balance_minor both
-- equal balance_minor in Postgres at the checkpoint. Returns the accounts that differ.
--
-- Two comparisons, because the lines and the account images come through different topics: the
-- first shows that the lines arrived, the second that the newest image did. The outer join also
-- fails an account that only one side has. A balance is on the account's normal side.
WITH silver AS (
    SELECT a.id AS account_id,
           a.balance_minor AS cached,
           coalesce(sum(CASE WHEN l.side = a.normal_side THEN l.amount_minor ELSE -l.amount_minor END), 0)
               AS from_lines
      FROM accounts a
      LEFT JOIN journal_lines l ON l.account_id = a.id
     GROUP BY a.id, a.balance_minor
)
SELECT account_id, silver.from_lines, silver.cached, source.balance_minor AS checkpoint
  FROM silver
  FULL JOIN checkpoint_balances source USING (account_id)
 WHERE silver.from_lines IS DISTINCT FROM source.balance_minor
    OR silver.cached IS DISTINCT FROM source.balance_minor
 ORDER BY account_id
