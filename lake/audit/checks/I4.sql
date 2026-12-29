-- I4: an entry is reversed at most once. Returns the entries that are reversed more often.
--
-- A second reversal gives the money back twice. It is balanced and can have a business key of its
-- own, so I1 and I3 pass. An entry that is not a reversal has no reverses_entry_id. Those must be
-- left out, because GROUP BY would put all of them in one group.
SELECT reverses_entry_id AS reversed_entry_id,
       count(*) AS reversals,
       list(id ORDER BY id) AS reversing_entry_ids
  FROM journal_entries
 WHERE reverses_entry_id IS NOT NULL
 GROUP BY reverses_entry_id
HAVING count(*) > 1
 ORDER BY reverses_entry_id
