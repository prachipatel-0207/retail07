Current PROD update, 16 December 2026: PROD is deployed and QA/PROD acceptance passed for the same 0.10.0 wheel. [PROD_ROLLOUT.md](PROD_ROLLOUT.md) contains locations, evidence and the approved QA-to-PROD workflow. Twelve cloud starts were used; no billing settings were changed.

Source update, 11 December 2026: non-inventory generation now uses [environment-specific Python/file source stores](INVENTORY_ONLY_SOURCE.md). The existing local runner keeps these under RETAIL_DATA_HOME; source migration is completed separately from a code push. Native Bronze/Silver wire contracts and environment checkpoints are preserved. The current CD workflow still deploys DEV definitions without an automatic DEV data test; the separately discussed native DEV acceptance gate is not claimed implemented.

# DEV, QA and PROD: configuration and delivery

The same code runs with an explicit environment. DEV's existing paths and source epoch are preserved. QA and PROD have independent source datasets and deployed catalogs/jobs. PROD operations require an approved, immutable QA-accepted release.

| Boundary | DEV | QA | PROD |
|---|---|---|---|
| Local SQL database | RetailPS07Simple | RetailPS07QA | RetailPS07Prod |
| Source epoch | retail-simple-v1 | retail-qa-v1 | retail-prod-v1 |
| Unity Catalog | retail_dev | retail_qa | retail_prod |
| ADLS prefix in each container | retail/dev | retail/qa | retail/prod |
| Event Hub in existing namespace | pos-dev | pos-qa | pos-prod |
| Local working data | data | data/environments/qa | data/environments/prod |
| Local cloud receipts | data/cloud-dev | data/environments/qa/cloud | data/environments/prod/cloud |

Each catalog owns separate Bronze, Silver storage/publication/control, quarantine and Gold schemas. Each stream has its own topic, Auto Loader schemas and Spark checkpoints. Catalog names are included in cloud checkpoint paths. Source SQL databases, runtime journals, outbox receipts, source CDC LSNs, cloud ingestion receipts, publication pointers and correction requests are separate. Never copy an environment's checkpoints, database transactions or publication control state into another environment.

These environments share the existing storage account, Databricks workspace, connector and Event Hubs namespace. This is logical isolation for the trial project; workspace administrators can access multiple environments. It is not separate subscription, network or administrator isolation.

## Everyday commands

All wrappers default to DEV. Always specify QA explicitly:

```powershell
.\databricks.ps1 jobs -Environment qa
.\flow.ps1 test -Environment qa -MaxStarts 5
.\flow.ps1 verify -Environment qa
.\databricks.ps1 reports -Environment qa
.\flow.ps1 status -Environment qa
.\flow.ps1 stop -Environment qa
```

A test creates an online purchase, an offline purchase, an explicitly labelled daytime batch snapshot, API captures and genuine inventory CDC. It uploads reference files to ADLS, publishes online events to the selected Event Hub, waits for all four Bronze jobs to succeed, then runs Silver. It does not change the normal daily export time. Verification writes environment-specific `preview/cloud-test.sql` and `state/all-sources-test-verification.json` with sale IDs, count deltas, SQL/Silver inventory reconciliation, cloud paths and run results.

Open the `retail_qa` catalog in Databricks to query QA. Use `retail_dev` for DEV. Master data stays in the selected ADLS reference folder; there are no separate master Bronze tables. Gold views calculate from the selected Silver publication.

Continuous generation runs only while the local flow process is running. Source cadences and Bronze minimum cadences are unchanged: random online 5â€“20 seconds, offline 30â€“90 seconds, daily closed-day batch export at 00:05 India time, CDC polling every 5 seconds, loyalty API every 300 seconds and cached public product replay daily. Cloud jobs are finite and coalesced to conserve credits. Silver runs after required Bronze inputs succeed, rather than on its own independent timer. Gold views use the current Silver publication after their one-time installation.

## QA bootstrap

Run once from the project, after installing the requirements. SQL Server Agent must be running; start it from Administrator PowerShell if Windows requires elevation.

```powershell
.\.venv\Scripts\python.exe scripts/setup_qa_cloud.py
.\source_sql\apply.ps1 -Database RetailPS07QA -EnableCdc
.\.venv\Scripts\python.exe scripts/prepare_qa.py
```

The QA seed has eight public cached products, two stores, one warehouse, twenty synthetic customers and twenty-four inventory balances. Public product responses are copied into a separate QA cache. DEV sales, SQL inventory, runtime state and cloud checkpoints are not copied. The seed loader is idempotent and refuses a different seed in an existing dataset. Reference generation uses a fixed QA seed timestamp for repeatability.

## CI and CD

Repository: https://github.com/prachipatel-0207/retail07

1. Pushes to main and pull requests run `local-foundation-ci`: lint, formatting, offline tests, wheel build and reference validation on a standard GitHub Windows runner. These checks have no Azure credentials and start no Azure jobs. Hosted CI runs only while this repository is public. No persistent Actions cache or uploaded artifacts are created.
2. Manually run `promote-dev-to-qa` on main. The local `retail07-kenexai` Windows runner uses its existing Azure CLI sign-in and Windows SQL identity. No Azure secret or personal access token is stored in the repository.
3. The DEV job tests the checked-out commit and builds one wheel into `data/ci/releases/<commit>-<run-id>`. Its SHA-256 manifest is checked before deployment. DEV job definitions are updated, preserving the existing bundle path and IDs. This stage does not generate DEV transactions or run a DEV data test.
4. GitHub waits for the repository owner's QA environment approval. After approval, QA deploys that identical wheel, runs the bounded five-start four-source test, verifies reconciliation and installs/validates Gold with one additional start. A failure stops promotion.
5. Select `promote_prod=true` to continue to the protected PROD stage after QA; GitHub waits for PROD environment approval. Alternatively use `promote-qa-to-prod` with an existing QA-accepted immutable release folder. PROD deploys that exact wheel, uses separate sources/checkpoints, and runs four-source, Silver and Gold acceptance (six starts). The combined QA/PROD workflow requires twelve remaining daily starts. No recurring cloud jobs are enabled. See [PROD_ROLLOUT.md](PROD_ROLLOUT.md) for release binding and completed initial rollout evidence.

To listen for approved deployments, keep this local command running:

```powershell
.\scripts\start_ci_runner.ps1
```

Ctrl+C stops the runner listener. It does not cancel already-submitted Databricks runs. The runner is not installed as a Windows service. Only the manual main-branch deployment workflow uses this local runner; pull requests use isolated hosted CI. Do not add pull-request triggers to the deployment workflow.

`RETAIL_DATA_HOME` is set to `C:\Projects\retail-platform\data` in deployment steps. This keeps durable environment state and the common credit guard stable across runner checkouts. Unit tests run without this setting. If the project is moved, update the deployment workflow and runner start path deliberately.

Manual release example:

```powershell
.\.venv\Scripts\python.exe -m retail.release build --path generated/releases/my-release
.\databricks.ps1 deploy -Environment dev -Release generated/releases/my-release
.\databricks.ps1 deploy -Environment qa -Release generated/releases/my-release
```

Use a new release folder for every build. Existing releases cannot be overwritten. Deployment checks the wheel hash and serializes changes across environments. Previous generated dist wheels are retained under `data/state/release-archive`; original ADLS data is untouched.

## Free Trial limits

Every cloud command checks that the existing subscription is Enabled, its offer is FreeTrial and its spending limit is On. Commands fail closed if those conditions change. No command upgrades the subscription, adds a payment method or changes a SKU/capacity. QA reuses existing paid-from-credit infrastructure rather than creating another workspace/storage account/namespace. The QA topic uses the existing namespace capacity.

All environments share one conservative **12 job-start limit per India calendar day**, stored in `data/state/trial-start-budget.json`. It includes coordinator, direct source/Silver/Gold and maintenance starts made by these scripts. A lost submission response retains its reserved slot. The cap limits starts, not dollars; Azure service use still consumes the remaining trial credit. Manual portal/API runs outside these scripts cannot be counted by the local guard. No cloud schedule, continuous cloud cluster or new billing method is enabled.

GitHub documents [free standard hosted compute for public repositories](https://docs.github.com/en/actions/concepts/billing-and-usage) and [environment approval gates](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments). This setup uses no larger runners, paid plan changes or persistent Actions artifact/cache storage.

## Recover an interrupted local deployment

If the PC sleeps or loses networking after cloud jobs were submitted, inspect the existing runs first. Read-only Databricks requests now retry transient DNS/connectivity failures. Source submissions retain idempotency tokens and their reserved start slots.

For a fully generated and uploaded QA test, run the manual promotion workflow with `existing_release` set to the original folder name from `data/ci/releases`. The workflow verifies the same wheel, reuses its DEV deployment and waits for QA approval. QA then acknowledges the already-submitted Silver cohort and finishes Gold. It does not regenerate purchases or rerun Bronze. A failed data run or incomplete upload requires explicit investigation; recovery does not conceal it. The release receipt records the original artifact commit, even when a newer controller performs recovery.

## Verified QA data checkpoint — 8 December 2026

All four Bronze jobs and Silver succeeded. Ten source-verification checks passed, including inventory matching SQL and both purchases matching across Bronze, Silver and native CDC. QA has ten distinct sales lines (six offline and four online), twenty-four current inventory balances and zero quarantined records in this valid-data test. The inventory CDC capture includes insert and update before/after operation codes 2, 3 and 4.

Bronze retains nine offline raw rows from two overlapping test snapshots. Silver has six distinct offline sale lines after business-key deduplication; adding four online lines gives ten accepted lines. The retained raw snapshots are expected. Recovery of the interrupted coordinator reused the same Silver publication and did not generate another purchase or repeat its Bronze/Silver jobs.

DEV inventory and publication stayed unchanged, and all 370 DEV ADLS raw-file fingerprints matched the baseline. The local proof is `data/state/environment-isolation-verification.json`. Current QA sale IDs and ready-to-run native comparison queries are in `data/environments/qa/preview/cloud-test.sql`. The release receipt is `data/environments/qa/state/databricks/release-validation.json` after Gold validation succeeds.

Gold installed fourteen logical views and all twelve checks passed. The completed acceptance used six cloud starts (four Bronze, one Silver and one Gold); recovery added no duplicate Bronze/Silver starts. The subscription was rechecked as Enabled / FreeTrial / spending limit On. The original credit balance was not assumed to remain $200.

Successful [GitHub delivery/recovery run](https://github.com/prachipatel-0207/retail07/actions/runs/48083598683). The original interrupted run remains visible as failed; it is retained as evidence of the local network interruption. The accepted native artifact is commit `f168eb0c66e7ede625ccf975a022a4d6fb26769e`, SHA-256 `54da6097bb36cf967f8bf696332063a5265ef3a9daf0e5cc3c8ccf576fbe802d`. The newer recovery controller reused that verified wheel.
