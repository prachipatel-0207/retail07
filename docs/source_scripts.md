# Current source script guide

Four sources remain API, batch, streaming and genuine native inventory CDC. Sales, customer/product/location/promotion references, loyalty, returns, replenishment, counts and the online outbox now use Python/file stores. SQL has only inventory balance/movement and minimal CDC/request support.

Use `flow.ps1` for the bounded local-to-Azure pipeline, `run.ps1` for local generation/Delta verification, `cloud.ps1` for transport commands and `databricks.ps1` for native job operations. Always select `-Environment qa` for QA; DEV is the default. DEV/QA source files are in separate `source/` directories under their data roots. No source or cloud checkpoint is copied between environments.

[Source ownership, commands and recovery](INVENTORY_ONLY_SOURCE.md), [full orchestration](full_automation.md), [environment and CI/CD guide](ENVIRONMENTS_AND_CICD.md). The active API/batch/CDC ADLS and Event Hubs/Databricks paths have been executed; earlier dated empty-source examples are historical.
