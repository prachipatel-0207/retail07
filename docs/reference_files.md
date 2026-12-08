# Simplified reference-file flow

The active design from 30 November 2026 is:

```text
API responses --------------------> Bronze API tables -----+
Daily offline sales/control files -> Bronze sales/control --+
Native SQL inventory CDC ---------> Bronze CDC tables ------+--> Silver rules --> dimensions/facts
Online SQL outbox -> Event Hubs ---> Bronze stream table ---+
                                                          |
Versioned raw reference files in ADLS ---------------------+
```

Reference files are batch-origin source data, not a fifth source. All four required
sources (API, batch, streaming and native CDC) remain. SQL Server still contains the
operational master tables used by the source application; those tables are unchanged.

## What is a file, and what is a table?

Raw masters are in `stretaildev6e0a1435`, landing container:

`retail/dev/reference/ready/<manifest SHA-256>/`

Each immutable version contains original NDJSON bytes and a checksummed manifest.
Files include products, locations, customers, memberships, promotions,
promotion_products, inventory_policies and suppliers. Original inventory_balances
seed files are retained as evidence, but Silver ignores them: the native CDC bootstrap
initializes inventory. Historical raw originals under older batch paths are retained
for audit; Bronze readers explicitly skip their master filenames.

The active `retail_dev.bronze` schema contains only these ten Delta tables:

| Table | Silver use |
|---|---|
| api_product_responses | Validated external product enrichment |
| api_customer_membership | Customer/membership API observations |
| store_sale_lines | Offline fact_sales input |
| online_sale_events | Online fact_sales input |
| source_control_totals | Offline completeness/amount reconciliation |
| inventory_balance_cdc | Inventory state/history from native images |
| inventory_movement_cdc | Signed movements and closing stock |
| return_lines | fact_returns input |
| physical_counts | Observed counts and stock variance |
| loyalty_ledger | Earn/reversal validation |

The raw API tables stay because they are API observations. The redundant SQL master
extract tables were removed. No dim/fact tables are put in Bronze.

## Silver reads files directly

- `reference_files.py` verifies file manifests, checksums and source epoch, preserves
  version/line provenance and deduplicates repeated copies of the same source version.
- `silver_store.py` reads only transactional Bronze Delta snapshots, then adds raw
  reference observations from the files to the existing Builder. Local input files
  are cached mirrors of the same ADLS reference versions and original source exports.
- `databricks_silver.py` provides the native reader: pinned Bronze table versions plus
  verified ADLS reference files. The migration exercised this reader and the existing
  dimension/SCD rules inside Databricks before retiring any table.
- Products feed dim_product; locations feed dim_store; customers/memberships feed
  dim_customer/customer_membership; promotions/eligibility feed dim_promotion and
  promotion_eligibility. Supplier data validates inventory-policy references.
- Existing validation, SCD, facts, quarantine and reprocessing rules are unchanged.
  The old `bronze_table` quarantine field remains a logical routing label for backward
  compatibility; a reference label does not imply a physical Bronze table exists.
- Reference observations do not make transaction-source freshness appear current.

Local Silver is fully rebuilt/published by the existing `run.ps1 silver` command.
The native reader and dimension-input preview are verified in Databricks. Full native
Silver fact/dimension publication is still the subsequent deployment milestone; the
migration does not relabel the local Silver output as cloud tables. The current native
Python adapter is bounded for this lab, not a million-row distributed benchmark.

## Commands and ongoing ingestion

```powershell
# Existing source generation is unchanged and separate.
.\run.ps1 start

# Upload references to reference/ready and transaction files to their own source path.
.\cloud.ps1 sync -Limit 8

# Existing online publication and native Bronze ingestion remain separate bounded steps.
.\cloud.ps1 publish -Limit 8
.\databricks.ps1 files
.\databricks.ps1 status
# After files succeeds:
.\databricks.ps1 stream
.\databricks.ps1 status
.\databricks.ps1 reports

# Rebuild local Silver from transactional Bronze plus reference files.
.\run.ps1 silver
```

Fresh mixed SQL exports are separated: master files go to reference/ready, while
return/count/loyalty files go to batch/ready. Daily sales and control files remain
together. Reading an SQL master snapshot does not create new source master records.
Raw immutable files are not deleted during reprocessing, so reference history and
late corrections remain available for SCD resolution and quarantine replay.

## Migration safeguards and evidence

All reference versions were uploaded and checksum read-back verified before the
native migration. The native job checked that ADLS raw payloads covered every old
master/seed table row, built a Silver dimension preview, then dropped only the eight
explicitly named reference tables. All ten retained table counts stayed unchanged.
Local reference Delta directories were reversibly archived outside the active Bronze
folder, with original observation identities/times preserved. All 18 existing local
Silver business-table hashes stayed identical after switching input readers.

Evidence is under `data/state/reference-migration/`, `data/state/reference-migration.json`
and `data/state/databricks/report-reference-migration.json`. Native table removal has
already been performed; it is not necessary to repeat the migration for normal runs.

The subscription must remain the existing enabled Free Trial with spending limit On.
No upgrade, payment change, spending-limit removal or Marketplace purchase is allowed.
Jobs remain finite, Standard-performance serverless runs with no recurring schedule.
