-- The accounts that a quarantined source transaction touches, through a line or through the
-- account's own row. Their balance in silver is not the source's any more, for good.
--
-- Only ids that silver or the source knows: a line on an account that exists nowhere is a reason to
-- quarantine its transaction, and leaves no account to call degraded.
WITH touched AS (
    SELECT account_id FROM quarantined_lines
    UNION
    SELECT TRY_CAST(coalesce(after, before) ->> 'id' AS BIGINT)
      FROM quarantined_events WHERE source_table = 'accounts'
)
SELECT account_id
  FROM touched
 WHERE account_id IN (SELECT id FROM accounts UNION ALL SELECT account_id FROM checkpoint_balances)
