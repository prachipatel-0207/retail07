param(
    [Parameter(Position=0)][ValidateSet('generate','inspect','ingest','tables','query','start','status','stop','silver','quality','reprocess','correct')]
    [string]$Action='inspect',
    [string]$RunId,
    [ValidateRange(2,50)][int]$Baskets=6,
    [string]$StartAt,
    [int]$Seed=7,
    [switch]$LiveApi,
    [string]$Sql,
    [string]$File,
    [ValidateSet('local','test')][string]$Profile='local',
    [ValidateRange(0,86400)][int]$DurationSeconds=0,
    [string]$QuarantineId,
    [string]$CorrectionFile,
    [string]$Reason,
    [ValidateSet('dev','qa','prod')][string]$Environment='dev'
)
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
if (-not (Test-Path -LiteralPath $python)) {
    throw 'Create .venv and install the requirements first. See START_HERE.md.'
}
$arguments = @('-m','retail.local_workflow',$Action,'--environment',$Environment,'--baskets',"$Baskets",'--seed',"$Seed")
if ($RunId) { $arguments += @('--run-id',$RunId) }
if ($StartAt) { $arguments += @('--start-at',$StartAt) }
if ($LiveApi) { $arguments += '--live-api' }
if ($Sql) { $arguments += @('--sql',$Sql) }
if ($File) { $arguments += @('--file',$File) }
if ($QuarantineId) { $arguments += @('--quarantine-id',$QuarantineId) }
if ($CorrectionFile) { $arguments += @('--correction-file',$CorrectionFile) }
if ($Reason) { $arguments += @('--reason',$Reason) }
if ($Action -eq 'start') { $arguments += @('--profile',$Profile,'--duration',"$DurationSeconds") }
Push-Location -LiteralPath $PSScriptRoot
try {
    $previousEncoding = $env:PYTHONIOENCODING
    $env:PYTHONIOENCODING = 'utf-8'
    & $python @arguments
    if ($LASTEXITCODE -ne 0) { throw 'Workflow failed. Read the error above; rerun the same RunId after fixing it.' }
} finally {
    $env:PYTHONIOENCODING = $previousEncoding
    Pop-Location
}
