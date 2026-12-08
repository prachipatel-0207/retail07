# Compatibility entry point. All deployment/run paths use the protected-trial controller.
param(
    [Parameter(Mandatory)][string]$WorkspaceHost,
    [string]$LandingRoot, [string]$CheckpointRoot, [string]$KafkaBootstrap, [string]$SecretScope,
    [ValidateSet('dev','uat','prod')][string]$Target='dev',
    [switch]$Deploy, [switch]$Run,
    [ValidateSet('api','batch','cdc','stream')][string]$Source='api'
)
$ErrorActionPreference='Stop'
$projectRoot = [System.IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..\..'))
$settings = Get-Content (Join-Path $projectRoot 'conf\azure.dev.json') -Raw | ConvertFrom-Json
if ($Target -ne 'dev' -or $WorkspaceHost.TrimEnd('/') -ne $settings.databricks_workspace_host.TrimEnd('/')) {
    throw 'Only the configured DEV protected-trial workspace is authorized.'
}
if ($Deploy) { & (Join-Path $projectRoot 'databricks.ps1') deploy }
if ($Run) { & (Join-Path $projectRoot 'databricks.ps1') $Source }
if (-not $Deploy -and -not $Run) { & (Join-Path $projectRoot 'databricks.ps1') status }
