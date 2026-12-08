param([string]$Url="http://127.0.0.1:8765",[Parameter(Mandatory)][string]$Output)
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
& $python -m retail.pipeline_cli --config $config fetch-loyalty --url $Url --output $Output
if ($LASTEXITCODE -ne 0) { throw 'Retail pipeline command failed' }
