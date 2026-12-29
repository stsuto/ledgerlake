-- I5: no merchant account has an available balance below zero. Returns the accounts that do.
--
-- Below zero, a merchant was paid money that it did not have. The balance is computed from the
-- lines, because the cached balance_minor can be wrong (I7, S2). What is held is not available.
--
-- Skips the degraded accounts: some of their lines are in quarantine, so the lines that silver has
-- do not add up to the balance. A payout whose capture is in quarantine would fail here for ever.
WITH merchant_accounts AS (
    SELECT a.id AS account_id,
           a.held_minor,
           coalesce(sum(CASE WHEN l.side = a.normal_side THEN l.amount_minor ELSE -l.amount_minor END), 0)
               AS from_lines
      FROM accounts a
      LEFT JOIN journal_lines l ON l.account_id = a.id
     WHERE a.code = 'MERCHANT_PAYABLE'
     GROUP BY a.id, a.held_minor
)
SELECT account_id, from_lines, held_minor, from_lines - held_minor AS available
  FROM merchant_accounts
 WHERE from_lines - held_minor < 0
   AND account_id NOT IN (SELECT account_id FROM degraded_accounts)
 ORDER BY account_id
