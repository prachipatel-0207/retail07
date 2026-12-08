param([int]$Port=8765)
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
& $python -m retail.pipeline_cli --config $config serve-loyalty --port $Port
if ($LASTEXITCODE -ne 0) { throw 'Retail pipeline command failed' }
