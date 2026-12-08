SELECT status, failed_rule, COUNT(*) AS records
FROM quarantine.records
GROUP BY status, failed_rule
ORDER BY status, records DESC;
