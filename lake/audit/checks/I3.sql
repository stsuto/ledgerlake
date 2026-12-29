-- I3: business_key is unique across silver. Returns the keys that are there more than once.
--
-- Two entries with one key are one business event that was posted twice: a customer is charged
-- twice. Each of the two is balanced and has an id of its own, so I1 and I8 pass.
SELECT business_key, count(*) AS copies, list(id ORDER BY id) AS entry_ids
  FROM journal_entries
 GROUP BY business_key
HAVING count(*) > 1
 ORDER BY business_key
