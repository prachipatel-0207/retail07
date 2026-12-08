param([Parameter(Mandatory)][string]$Delivery,[Parameter(Mandatory)][string]$Output,[double]$Rate=0.02)
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
& $python -m retail.pipeline_cli --config $config inject-faults --delivery $Delivery --output $Output --rate $Rate
if ($LASTEXITCODE -ne 0) { throw 'Retail pipeline command failed' }
