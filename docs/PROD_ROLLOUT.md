# PROD implementation and approved QA-to-PROD promotion

Status, 16 December 2026: PROD code and workflow support are implemented and locally tested. Initial native rollout is pending SQL Server Agent startup and fresh acceptance of the exact 0.10.0 release. Do not describe PROD as deployed until `prod-rollout.json` reports PASS. The existing user identity remains in use; a service principal is optional follow-up work.

## Isolation

| Component | PROD target |
|---|---|
| Local source/files/checkpoints | `data/environments/prod/` |
| SQL database | `RetailPS07Prod` |
| SQL business tables | `dbo.inventory_balance`, `dbo.inventory_movement` |
| SQL support | dataset identity, command receipts, CDC fence, schema migrations |
| Source epoch | `retail-prod-v1` |
| ADLS prefixes in existing containers | `retail/prod/` |
| Unity Catalog | `retail_prod` |
| Event Hub / consumer group | `pos-prod` / `bronze-prod` |
| Service credential | `retail_eventhubs_prod` |

All three environments reuse the existing protected Free Trial subscription, workspace, storage account and Standard/1-TU Event Hubs namespace. Setup refuses a different namespace tier/capacity and never increases it. It creates logical PROD paths, a topic/consumer group, metadata and minimum data-access assignments. No second Azure workspace, storage account, SQL VM or persistent compute is provisioned.

The initial source is eight cached public products, two stores, one warehouse and twenty synthetic customers, with 24 fresh stock keys. Only approved public reference material is reused; DEV/QA purchases, balances, offsets and runtime state are not copied. Seed loading is idempotent and refuses a different seed/epoch in existing inventory.

## Approval and release binding

`retail.production` requires the exact wheel's `qa-validation.json`: QA status PASS, all ten named source checks true, all twelve named Gold checks PASS and the same commit/wheel/SHA manifest. An explicit approval reason is recorded. A frozen, hashed QA receipt is retained under `data/environments/prod/state/qa-acceptance/`; later QA runs cannot invalidate an already approved PROD release. Wheel or frozen-proof tampering blocks PROD operations.

`prod-approval.json` is a local operational guard, not a substitute for filesystem access controls or GitHub environment security. `_prod_approved` in configuration is not accepted as authorization. PROD SQL schema setup also verifies the approved release. Ordinary PROD deployment refuses a wheel different from the approved one.

## GitHub workflows

- `promote.yml` keeps the existing manually initiated DEV deployment and QA acceptance. Select `promote_prod=true` to request the subsequent protected `prod` stage. It requires 12 remaining daily starts before opening the full QA/PROD release. PROD waits for QA success and its environment approval.
- `promote-prod.yml` promotes an existing QA-accepted `commitSHA-runID` release from the persistent local release directory. This supports promotion on another day without rebuilding or regenerating QA data.
- Both use the existing Windows self-hosted runner and shared concurrency group. The runner, SQL engine and SQL Agent must be available. The configured PROD environment has one required reviewer and permits branch `main` only.
- Push/PR CI remains Windows-only and starts no Azure jobs. DEV full native acceptance is still not automatically added by this PROD change; it remains a separate known improvement.

## Local approved rollout

After building an immutable release and deploying that exact release's definitions to DEV:

```powershell
.\.venv\Scripts\python.exe -m retail.ci_delivery --release <release-folder>
.\.venv\Scripts\python.exe -m retail.production promote --release <same-release-folder> --reason "Explicitly approved PROD rollout"
```

The first command performs QA source/Silver/Gold acceptance. The second verifies that receipt, checks the Free Trial and budget, records explicit approval, applies the minimal PROD SQL schema/CDC, seeds isolated file/inventory data, configures existing-cloud metadata, deploys the same wheel and runs PROD source/Silver/Gold acceptance. The SQL setup never resets registered inventory. The correction/proposal JSON files from earlier investigations are not submitted by this flow.

A fresh environment acceptance needs four Bronze starts, one Silver start and one Gold validation start. QA plus PROD uses up to twelve starts, leaving no retry slots that day. Split promotion across days when necessary; do not reset/increase the shared cap. Starts are not a dollar budget. Every network/submission path retains the protected Enabled/FreeTrial/spending-limit-On checks. If credit expires or is exhausted, stop; never upgrade or remove the spending limit.

Supported CLI submissions reserve the shared budget. Runs started directly in the Databricks UI are outside the local ledger, so the ledger alone cannot account for them.

## Evidence and recovery

Accepted results are saved to each environment's `state/databricks/release-validation.json`, plus `qa-validation.json` / `prod-validation.json` in the immutable release directory. PROD also writes `state/prod-rollout.json`. Four-source query examples are under the environment's `preview/cloud-test.sql`.

If interrupted, inspect saved run IDs first. The existing sealed-cohort resume path reuses completed input delivery and active jobs instead of generating another test. Do not erase SQL data, source state or checkpoints to retry.

To revert code, review data-contract compatibility and promote a previous QA-accepted immutable wheel through the same approval/budget path. This does not reset source data or restore old table contents. No automatic destructive rollback is performed.
