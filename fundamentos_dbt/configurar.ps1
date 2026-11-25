param(
    [string]$DatabricksHost,
    [string]$HttpPath,
    [string]$Catalog = 'workspace',
    [string]$Schema = 'taller_dbt_analytics',
    [string]$RawSchema = 'taller_dbt_raw',
    [ValidateSet('dev', 'pat')][string]$Target = 'dev'
)
$ErrorActionPreference = 'Stop'
if (-not $DatabricksHost) { $DatabricksHost = Read-Host 'Server hostname del SQL Warehouse' }
if (-not $HttpPath) { $HttpPath = Read-Host 'HTTP Path del SQL Warehouse' }
$DatabricksHost = ($DatabricksHost.Trim() -replace '^https?://', '').TrimEnd('/')
$HttpPath = $HttpPath.Trim()
if ($DatabricksHost -notmatch '^[a-zA-Z0-9.-]+$') { throw 'El hostname debe ser solo el dominio, sin rutas.' }
if ($HttpPath -notmatch '^/(sql/1[.]0/warehouses/[^/\s]+|sql/protocolv1/o/[^/\s]+/[^/\s]+)$') {
    throw 'Copia el HTTP Path completo desde Connection details en Databricks.'
}
$settings = [ordered]@{
    DBT_DATABRICKS_HOST = $DatabricksHost
    DBT_DATABRICKS_HTTP_PATH = $HttpPath
    DBT_DATABRICKS_CATALOG = $Catalog
    DBT_DATABRICKS_SCHEMA = $Schema
    DBT_RAW_SCHEMA = $RawSchema
    DBT_TARGET = $Target
}
$settings | ConvertTo-Json | Set-Content -LiteralPath (Join-Path $PSScriptRoot 'config\conexion.local.json') -Encoding UTF8
Write-Host 'Conexion guardada. Ejecuta: .\dbt.ps1 debug'
