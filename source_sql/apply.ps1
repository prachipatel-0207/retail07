param([string]$Server = 'localhost', [switch]$EnableCdc,
    [ValidateSet('RetailPS07','RetailPS07Simple','RetailPS07QA','RetailPS07Prod')][string]$Database='RetailPS07Simple', [string]$ApprovedProdRelease='')
$ErrorActionPreference = 'Stop'
if ($Database -eq 'RetailPS07Prod') {
    if (-not $ApprovedProdRelease) { throw 'PROD schema setup requires an approved QA release.' }
    & (Join-Path $PSScriptRoot '..\.venv\Scripts\python.exe') -m retail.production check --release $ApprovedProdRelease
    if ($LASTEXITCODE -ne 0) { throw 'PROD release approval verification failed.' }
}
$scripts = @('00_create_database.sql','01_create_source_tables.sql')
if ($EnableCdc) { $scripts += '02_enable_cdc.sql' }
$scripts += @('03_verify_schema.sql','04_test_constraints.sql')
foreach ($script in $scripts) {
    Write-Host "Running $script on $Server / $Database"
    # Render the explicitly allowed
    # project database name into reviewable setup copies. Never accepts arbitrary SQL.
    $setupDirectory = Join-Path $PSScriptRoot "..\data\state\schema-setup\$Database"
    New-Item -ItemType Directory -Force -Path $setupDirectory | Out-Null
    $renderedPath = Join-Path $setupDirectory $script
    $sqlText = [System.IO.File]::ReadAllText((Join-Path $PSScriptRoot $script)).Replace('RetailPS07',$Database)
    [System.IO.File]::WriteAllText($renderedPath,$sqlText,[System.Text.UTF8Encoding]::new($false))
    & sqlcmd -S $Server -E -C -I -b -l 8 -f 65001 -i $renderedPath
    if ($LASTEXITCODE -ne 0) { throw "SQL script failed: $script (exit $LASTEXITCODE)" }
}
Write-Host "$Database source schema deployment and verification completed."
