param(
    [Parameter(Position=0)][ValidateSet('status','sync','publish','capture','ingest','tables','query')]
    [string]$Action='status',
    [ValidateSet('dev','qa','prod')][string]$Environment='dev',
    [ValidateRange(1,100)][int]$Limit=8,
    [ValidateRange(5,300)][int]$Seconds=30,
    [string]$Sql
)
$ErrorActionPreference = 'Stop'
$python = Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
$arguments = @('-m','retail.trial_cloud',$Action,'--environment',$Environment,'--limit',"$Limit",'--seconds',"$Seconds")
if ($Sql) { $arguments += @('--sql',$Sql) }
Push-Location -LiteralPath $PSScriptRoot
try {
    $previousEncoding = $env:PYTHONIOENCODING
    $env:PYTHONIOENCODING = 'utf-8'
    & $python @arguments
    if ($LASTEXITCODE -ne 0) { throw 'Cloud step failed; fix the reported error and repeat the same command.' }
} finally {
    $env:PYTHONIOENCODING = $previousEncoding
    Pop-Location
}
