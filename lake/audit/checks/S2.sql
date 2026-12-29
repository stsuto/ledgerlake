-- S2: for each account, the balance computed from its lines and the cached balance_minor both
-- equal balance_minor in Postgres at the checkpoint. Returns the accounts that differ.
--
-- Two comparisons, because the lines and the account images come through different topics: the
-- first shows that the lines arrived, the second that the newest image did. The outer join also
-- fails an account that only one side has. A balance is on the account's normal side.
--
-- Skips the degraded accounts: a part of their history is in quarantine, so silver cannot have the
-- source's balance. The id to skip is the joined one, whichever side it comes from: with the id of
-- one side, which is NULL if only the other has the account, NOT IN would hide a missing account.
--
-- One difference counts for a degraded account too: the source has it, silver does not, and its
-- opening is not in quarantine. Then change capture has lost the opening. All that was posted to
-- the account since is in quarantine because of C3, so no other check would block the run.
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
 WHERE (silver.from_lines IS DISTINCT FROM source.balance_minor
        OR silver.cached IS DISTINCT FROM source.balance_minor)
   AND (account_id NOT IN (SELECT account_id FROM degraded_accounts)
        OR (silver.cached IS NULL AND NOT EXISTS (
               SELECT 1 FROM quarantined_events opening
                WHERE opening.source_table = 'accounts' AND opening.op = 'c'
                  AND TRY_CAST(opening.after ->> 'id' AS BIGINT) = account_id)))
 ORDER BY account_id
