param([Parameter(Mandatory)][string]$InputPath,[Parameter(Mandatory)][string]$Output)
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
& $python -m retail import-cache --input $InputPath --output $Output
if ($LASTEXITCODE -ne 0) { throw 'Product cache import failed' }
