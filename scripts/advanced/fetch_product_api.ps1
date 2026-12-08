param([Parameter(Mandatory)][string[]]$Barcodes,[Parameter(Mandatory)][string]$Output)
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
& $python -m retail.pipeline_cli --config $config fetch-products --barcodes $Barcodes --output $Output
if ($LASTEXITCODE -ne 0) { throw 'Retail pipeline command failed' }
