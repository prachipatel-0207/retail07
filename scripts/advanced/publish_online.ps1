param([int]$Limit=100,[string]$Output,[switch]$Send)
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '..\..\.venv\Scripts\python.exe'
$config = Join-Path $PSScriptRoot '..\..\conf\source.local.json'
$arguments = @('-m','retail.source_cli','--config',$config,'publish-online','--limit',$Limit)
if ($Send) { $arguments += '--send' } else { if (-not $Output) { throw 'Preview requires -Output' }; $arguments += @('--output',$Output) }
& $python @arguments
if ($LASTEXITCODE -ne 0) { throw 'Online source delivery failed' }
