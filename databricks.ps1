param([Parameter(Position=0)][ValidateSet('configure','deploy','files','api','batch','cdc','watch','stream','replay','migrate-references','migrate-columns','silver','gold','reprocess','correct','status','jobs','logs','reports')][string]$Action='status',
    [ValidateSet('dev','qa','prod')][string]$Environment='dev',
    [string]$Release='',
    [string]$QuarantineId='', [string]$CorrectionFile='', [string]$Reason='',
    [ValidateRange(10,7200)][int]$DurationSeconds=3600,
    [ValidateRange(1,12)][int]$MaxStarts=4)
$ErrorActionPreference = 'Stop'
Push-Location -LiteralPath $PSScriptRoot
try {
    $stepArguments = @('-m', 'retail.databricks_deploy', $Action, '--environment', $Environment)
    if ($Release) { $stepArguments += @('--release', $Release) }
    if ($Action -eq 'watch') { $stepArguments += @('--duration', "$DurationSeconds", '--max-starts', "$MaxStarts") }
    if ($Action -eq 'correct') {
        $stepArguments += @('--quarantine-id', $QuarantineId, '--payload-file', $CorrectionFile, '--reason', $Reason)
    }
    & .\.venv\Scripts\python.exe @stepArguments
    if ($LASTEXITCODE -ne 0) { throw 'Databricks step failed. Billing settings were not changed.' }
} finally { Pop-Location }
