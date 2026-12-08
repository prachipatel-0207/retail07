param([Parameter(Mandatory)][string]$Delivery,[Parameter(Mandatory)][ValidateSet("api","batch","cdc")][string]$SourceType,[string]$Root="data/bronze")
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
& $python -m retail.pipeline_cli --config $config local-bronze --delivery $Delivery --source-type $SourceType --root $Root
if ($LASTEXITCODE -ne 0) { throw 'Retail pipeline command failed' }
