# Source script guide

The current commands, implementation status and verification boundary are consolidated in
`../START_HERE.md` and `implementation_status.md`. The four sources remain API, batch,
streaming and CDC. Earlier empty-source tests have been superseded by populated SQL/Delta
acceptance evidence in generated/bronze-acceptance-v1.

Use run.ps1 for generate, inspect, ingest, tables and query. Current files and Delta tables
live in data/. Individual PowerShell commands are grouped in scripts/advanced/; earlier
acceptance scripts are in scripts/checks/. Source implementation is in src/retail/.
The live Azure broker and workspace paths have not yet been executed.
