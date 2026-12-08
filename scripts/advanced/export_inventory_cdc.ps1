param([Parameter(Mandatory)][ValidateSet('dbo_inventory_balance','dbo_inventory_movement')][string]$CaptureInstance,[Parameter(Mandatory)][string]$FromLsn,[Parameter(Mandatory)][string]$ToLsn,[Parameter(Mandatory)][string]$Output,[int]$Limit=10000)
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
& $python -m retail.source_cli --config $config export-cdc --capture-instance $CaptureInstance --from-lsn $FromLsn --to-lsn $ToLsn --limit $Limit --output $Output
if ($LASTEXITCODE -ne 0) { throw 'Native CDC interval export failed' }
