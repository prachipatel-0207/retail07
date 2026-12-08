param([Parameter(Mandatory)][string]$BusinessDate,[Parameter(Mandatory)][string]$Output)
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
& $python -m retail.source_cli --config $config export-store-batch --date $BusinessDate --output $Output
if ($LASTEXITCODE -ne 0) { throw 'Store batch export failed' }
