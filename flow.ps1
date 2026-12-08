param(
 [Parameter(Position=0)][ValidateSet('start','test','verify','status','stop')][string]$Action='status',
 [ValidateSet('dev','qa','prod')][string]$Environment='dev',
 [ValidateRange(10,7200)][int]$DurationSeconds=3600,
 [ValidateRange(5,12)][int]$MaxStarts=8,
 [ValidateRange(300,7200)][int]$DrainSeconds=3600
)
$ErrorActionPreference='Stop'
Push-Location -LiteralPath $PSScriptRoot
try {
 & .\.venv\Scripts\python.exe -u -m retail.full_flow $Action --duration $DurationSeconds --max-starts $MaxStarts --drain-seconds $DrainSeconds --environment $Environment
 if ($LASTEXITCODE -ne 0) { throw 'Full flow stopped. Inspect data/state/full-flow.json. Billing settings were not changed.' }
} finally { Pop-Location }
