param([Parameter(Mandatory)][string]$RunId,[int]$Baskets=100,[string]$StartAt="2026-11-04T10:00:00Z")
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
& $python -m retail.pipeline_cli --config $config simulate --run-id $RunId --baskets $Baskets --start-at $StartAt
if ($LASTEXITCODE -ne 0) { throw 'Retail pipeline command failed' }
