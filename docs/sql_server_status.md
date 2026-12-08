# Current SQL status — 23 November 2026

The user approved the local instance name repair, SQL restart and Agent start.
Registered name now matches Prachi-Patel; SQL Server and SQL Server Agent are running.
Native capture/cleanup jobs for RetailPS07 are configured. Both inventory tables and the
private deployment capture-fence table are tracked by real native CDC.

Loaded the reviewed 667-product / 12-location reference seed and 8,004 initial stock keys.
Source transactions and physical-count records are now populated. An inactive product and
location named CDC-PROBE demonstrate true committed INSERT/UPDATE/DELETE capture.

The six schema rejection tests passed, with fixtures rolled back. Seven grouped populated
SQL acceptance checks passed, including native operations 1/2/3/4. See
`generated/bronze-acceptance-v1/sql-report.json`. Source stock and points reconcile to ledgers.

Repair initially encountered Agent startup readiness; retry after Agent became ready succeeded.
The helper now avoids unnecessary repeat restarts and retries capture setup during startup.
No Azure or old project files were changed. Instance repair/job creation were explicitly approved.
