# Azure development deployment

Update, 27 November 2026: the user-created `ps07retail` workspace is available with
the subscription still Free Trial/limit On. Native serverless jobs and project
storage connections are now configured. See [databricks_bronze.md](databricks_bronze.md).
The older eligibility/deferred-deployment notes below are historical, not a reason
to upgrade or remove the limit. The actual protected subscription is checked before
every deployment/run command.

Current protected-trial implementation: see [trial_cloud.md](trial_cloud.md) for
the four-source ADLS/Event Hubs path and `cloud.ps1`. The user strictly forbids
upgrading this subscription, removing its spending limit or any extra payment.
The remaining Databricks steps below are deferred design, not authorization.

Verified on 2026-11-26. Non-secret resource settings are recorded in
`conf/azure.dev.json`; this file is a deployment reference, not an automatically
loaded runtime configuration. No passwords, account keys or tokens belong there.

## Provisioned

- Subscription: `6e0a1435-e4c9-4900-b0ed-cc79ac57aae8`.
- Existing resource group: `retail_platform`, East US.
- ADLS Gen2 account: `stretaildev6e0a1435`, Standard LRS, Hot, hierarchical namespace.
- Private containers: `landing`, `lakehouse`, `checkpoints`.
- HTTPS required, minimum TLS 1.2, anonymous blob access disabled, shared keys disabled.
- Signed-in project user has Storage Blob Data Contributor scoped to this account.
- Authentication uses Azure CLI/Entra credentials, with no storage keys.

## Upload and inspect

Open PowerShell in `C:\Projects\retail-platform`. Sign in using `az login` if needed.
The upload wrapper verifies the local delivery manifest and file hashes, writes to
staging, then renames the complete delivery into the ready directory. Repeating the
same verified upload checks the existing bytes without creating another delivery.

```powershell
.\scripts\advanced\upload_adls.ps1 -Delivery data/landing/api/scheduled/local/loyalty_api/00000000 -SourceType api -Account stretaildev6e0a1435
.\scripts\advanced\upload_adls.ps1 -Delivery data/landing/batch/scheduled/2026-11-02/r0001/sales -SourceType batch -Account stretaildev6e0a1435
.\scripts\advanced\upload_adls.ps1 -Delivery data/landing/cdc/bootstrap -SourceType cdc -Account stretaildev6e0a1435
```

These are historical sample deliveries from the isolated `retail-simple-v1` dataset,
not newly generated transactions. The API sample contains two loyalty HTTP observations;
the batch sample contains five sales lines and three control records; the CDC bootstrap
contains 16,008 records. This does not yet upload subsequent CDC changes or all history.

In Azure Portal, open retail_platform > stretaildev6e0a1435 > Storage browser >
Blob containers > landing > retail > dev. Each source has ready/<manifest digest>/
with the original NDJSON files and manifest. Use Entra/user-account authentication.
Local files, SQL inventory, and local Bronze/Silver tables are unchanged by uploading.

The three deliveries above were uploaded successfully and replayed successfully.
Verification re-downloaded every stored manifest and data file and checked the
SHA-256 hashes. All three returned `already_published: true` on replay. The local
verification report is `data/state/azure-first-upload.json` (ignored by Git).

## Databricks eligibility and remaining work

The live subscription reports FreeTrial_2014-09-01 with spendingLimit On.
Microsoft currently requires a subscription other than Free Trial for Azure Databricks:
https://learn.microsoft.com/en-us/azure/databricks/getting-started/free-trial

No subscription conversion or spending-limit change was performed. Databricks is
not provisioned. Event Hubs is now provisioned for the protected-trial workflow.
ADLS landing files are not Databricks Bronze tables. Do not resolve Databricks
eligibility by upgrading this subscription; that is explicitly forbidden.

After eligibility is resolved:

1. Check regional service availability, vCPU quota, and current supported runtime/node types.
2. Create a Unity Catalog-enabled Databricks workspace and an Access Connector managed identity.
3. Grant that identity container-scoped data access, then configure storage credentials,
   external locations/volumes, and the retail_dev catalog's managed storage.
4. Authenticate the Databricks CLI; configure workspace host, landing/checkpoint paths.
5. Deploy/run file ingestion first; compare Bronze rows and verify an unchanged replay.
   The existing combined job also requires Event Hubs settings, so adapt task selection
   before using it for this file-only milestone.
6. Provision Event Hubs, configure secrets, publish SQL outbox messages and verify Kafka
   ingestion/checkpoint recovery. Do not upload the local SQLite broker as a cloud stream.
7. Port and verify Silver processing on Databricks, then implement Gold KPI views and CI/CD.

Use separate dev/uat/prod paths, catalogs and checkpoints; deploy dev first. The local
source runner does not yet upload continuously to ADLS or publish automatically to Event Hubs.
No ADF linked services are needed.
