param()
$ErrorActionPreference = 'Stop'
$runner = Join-Path $PSScriptRoot '..\data\ci\runner\run.cmd'
if (-not (Test-Path -LiteralPath $runner)) { throw 'GitHub runner is not registered yet.' }
Write-Host 'Listening for approved manual DEV/QA deployments. Ctrl+C stops this local runner.'
& $runner
