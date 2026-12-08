param([Parameter(Mandatory)][string]$Output,[Parameter(Mandatory)][string]$State)
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
& $python -m retail.pipeline_cli --config $config bootstrap-cdc --output $Output --state $State
if ($LASTEXITCODE -ne 0) { throw 'Retail pipeline command failed' }
