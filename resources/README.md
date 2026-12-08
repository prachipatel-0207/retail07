# Databricks bundle resources

Four finite Bronze jobs (`api`, `batch`, `cdc`, `stream`) and one serialized Silver job are deployed per environment. Gold installation/validation uses the Silver job's `gold` operation. Runtime recurrence belongs to the guarded local coordinator; no Azure job schedules are enabled.

DEV and QA share existing trial services with separate catalogs, source identities, SQL databases, stream topics, data paths and checkpoints. PROD is configuration only and execution is blocked. GitHub hosted CI tests the public repository without Azure credentials. The manually dispatched local deployment workflow builds one verified wheel, deploys DEV, waits for QA approval and tests QA using the same wheel.

See [environment and CI/CD guide](../docs/ENVIRONMENTS_AND_CICD.md) and [independent job guide](../docs/independent_jobs.md). All environments share one 12-start daily local guard and the unchanged protected Free Trial subscription.
