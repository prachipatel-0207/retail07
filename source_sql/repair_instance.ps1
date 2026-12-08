param([switch]$Apply)
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path $PSScriptRoot -Parent
$logFolder = Join-Path $projectRoot 'generated\sql-repair'
New-Item -ItemType Directory -Force -Path $logFolder | Out-Null
Start-Transcript -Path (Join-Path $logFolder 'repair.log') -Append | Out-Null
try {
    if (-not $Apply) { Write-Host 'Plan: repair local registration, restart SQL, start Agent and configure RetailPS07 CDC.'; return }
    $principal = New-Object Security.Principal.WindowsPrincipal([Security.Principal.WindowsIdentity]::GetCurrent())
    if (-not $principal.IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)) { throw 'Run approved repair from elevated PowerShell.' }
    $repairSql = @'
SET NOCOUNT ON;
IF CONVERT(int,SERVERPROPERTY('IsClustered'))<>0 OR CONVERT(int,SERVERPROPERTY('IsHadrEnabled'))<>0
 THROW 51000,'Repair restricted to standalone local instance.',1;
IF EXISTS(SELECT 1 FROM sys.remote_logins) OR EXISTS(SELECT 1 FROM sys.servers WHERE server_id<>0)
 THROW 51000,'Review linked/remote dependencies first.',1;
IF EXISTS(SELECT 1 FROM sys.databases WHERE is_published=1 OR is_subscribed=1 OR is_distributor=1)
 THROW 51000,'Review replication first.',1;
DECLARE @old sysname=(SELECT name FROM sys.servers WHERE server_id=0);
DECLARE @new sysname=CONVERT(sysname,SERVERPROPERTY('ServerName'));
IF @old<>@new
BEGIN
 IF @old<>N'DESKTOP-1LVN7AL' OR @new<>N'Prachi-Patel' THROW 51000,'Unexpected server identity.',1;
 EXEC master.dbo.sp_dropserver @server=@old;
 EXEC master.dbo.sp_addserver @server=@new,@local='local';
END;
'@
    $alreadyCorrect = & sqlcmd -S localhost -E -C -I -b -h -1 -W -Q "SET NOCOUNT ON; SELECT CASE WHEN @@SERVERNAME=CONVERT(sysname,SERVERPROPERTY('ServerName')) THEN 1 ELSE 0 END;"
    if ($LASTEXITCODE -ne 0) { throw 'Cannot read server identity.' }
    & sqlcmd -S localhost -E -C -I -b -l 8 -Q $repairSql
    if ($LASTEXITCODE -ne 0) { throw 'Repair failed; services not restarted.' }
    if (($alreadyCorrect -join '').Trim() -ne '1') { Restart-Service -Name MSSQLSERVER -Force -ErrorAction Stop }
    (Get-Service MSSQLSERVER).WaitForStatus('Running', [TimeSpan]::FromSeconds(60))
    Start-Service -Name SQLSERVERAGENT -ErrorAction Stop
    (Get-Service SQLSERVERAGENT).WaitForStatus('Running', [TimeSpan]::FromSeconds(60))
    & sqlcmd -S localhost -E -C -I -b -l 15 -Q "IF @@SERVERNAME<>CONVERT(sysname,SERVERPROPERTY('ServerName')) THROW 51000,'Name mismatch remains.',1; SELECT @@SERVERNAME AS server_name;"
    if ($LASTEXITCODE -ne 0) { throw 'Post-restart verification failed.' }
    $cdcReady = $false
    for ($attempt=0; $attempt -lt 5; $attempt++) {
        & sqlcmd -S localhost -E -C -I -b -l 15 -i (Join-Path $PSScriptRoot '02_enable_cdc.sql')
        if ($LASTEXITCODE -eq 0) { $cdcReady = $true; break }
        Start-Sleep -Seconds 3
    }
    if (-not $cdcReady) { throw 'Agent/CDC did not become ready; inspect the transcript.' }
    & (Join-Path $PSScriptRoot 'apply.ps1') -Server localhost
    Write-Host 'SQL restart, CDC setup and table tests passed.'
} finally { Stop-Transcript | Out-Null }
