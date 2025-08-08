SELECT *, 'Competition A' AS competition
FROM comp_a.matches
UNION ALL
SELECT *, 'Competition B' AS competition
FROM comp_b.matches
ORDER BY match_date ASC, competition;
