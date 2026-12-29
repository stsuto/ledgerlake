-- I2: every entry has at least two lines. Returns the entries with fewer.
--
-- Starts from the entries, with an outer join: an entry whose lines never arrived has none to look
-- at, and I1, which starts from the lines, cannot see it. Lines are counted by id, so that a row
-- that was applied twice does not pass for the second line.
SELECT e.id AS entry_id, count(DISTINCT l.id) AS lines
  FROM journal_entries e
  LEFT JOIN journal_lines l ON l.entry_id = e.id
 GROUP BY e.id
HAVING count(DISTINCT l.id) < 2
 ORDER BY e.id
