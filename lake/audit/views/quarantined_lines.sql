-- The journal lines that are in the source and, because their source transaction is in quarantine,
-- not in silver. One row per row image: a new image counts plus one, an old one minus one, so an
-- inserted line counts once, a deleted line takes one away, and a changed line does both.
--
-- A line's currency is its entry's. The entry may be in quarantine too, or in silver from before.
-- If it is nowhere, the currency is NULL: the line then counts, and its amount belongs to no
-- total, which is also how the checkpoint sees it.
WITH images AS (
    SELECT 1 AS direction, after AS image
      FROM quarantined_events WHERE source_table = 'journal_lines' AND after IS NOT NULL
    UNION ALL
    SELECT -1, before
      FROM quarantined_events WHERE source_table = 'journal_lines' AND before IS NOT NULL
), entries AS (
    -- One row per entry, so that the join cannot repeat a line. Silver's currency first: if the
    -- entry was changed in quarantine, that is still the total in which silver counts its lines.
    SELECT id, coalesce(min(currency) FILTER (WHERE published), min(currency)) AS currency
      FROM (SELECT id, currency, true AS published FROM journal_entries
            UNION ALL
            SELECT after ->> 'id', after ->> 'currency', false
              FROM quarantined_events WHERE source_table = 'journal_entries' AND after IS NOT NULL)
     GROUP BY id
)
SELECT direction,
       TRY_CAST(image ->> 'account_id' AS BIGINT)    AS account_id,
       entries.currency,
       image ->> 'side'                              AS side,
       TRY_CAST(image ->> 'amount_minor' AS HUGEINT) AS amount_minor
  FROM images
  LEFT JOIN entries ON entries.id = image ->> 'entry_id'
