param([Parameter(Mandatory)][string]$Delivery,[Parameter(Mandatory)][ValidateSet("api","batch","cdc")][string]$SourceType,[Parameter(Mandatory)][string]$Account,[string]$FileSystem="landing",[string]$Prefix="retail/dev")
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
& $python -m retail.pipeline_cli --config $config upload-adls --delivery $Delivery --source-type $SourceType --account $Account --filesystem $FileSystem --prefix $Prefix
if ($LASTEXITCODE -ne 0) { throw 'Retail pipeline command failed' }
