# Contracts

Canonical JSON Schema files live in `src/retail/contracts/` and are packaged in the wheel.
Schema validation is followed by key/reference and business validation in `retail.validation`.
Money uses decimal strings at the JSON boundary; SQL/Delta will use fixed decimal types.
Sales accept legacy v1 and nested denormalized v2 payloads. See denormalized_sales.md.
Native CDC preserves source snapshot/change envelopes and ingestion provenance.
The four-source local workflow is documented in ../START_HERE.md.
