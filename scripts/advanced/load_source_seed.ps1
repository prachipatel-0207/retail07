param([string]$Delivery="data/reference/source-seed")
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
& $python -m retail.pipeline_cli --config $config load-seed --delivery $Delivery
if ($LASTEXITCODE -ne 0) { throw 'Retail pipeline command failed' }
