# Pasar los argumentos tal como se haria con dbt: .\dbt.ps1 build --select staging
$ErrorActionPreference = 'Stop'
$dbtArguments = @($args)
if ($dbtArguments.Count -eq 0) { $dbtArguments = @('debug') }
$settingsPath = Join-Path $PSScriptRoot 'config\conexion.local.json'
if (Test-Path -LiteralPath $settingsPath) {
    $settings = Get-Content -LiteralPath $settingsPath -Raw | ConvertFrom-Json
    foreach ($setting in $settings.PSObject.Properties) {
        if ($setting.Name -like 'DBT_*') {
            [Environment]::SetEnvironmentVariable($setting.Name, [string]$setting.Value, 'Process')
        }
    }
}
foreach ($requiredName in @('DBT_DATABRICKS_HOST', 'DBT_DATABRICKS_HTTP_PATH')) {
    if (-not [Environment]::GetEnvironmentVariable($requiredName, 'Process')) {
        throw 'Faltan los datos de conexion. Ejecuta .\configurar.ps1 primero.'
    }
}
if ($env:DBT_TARGET -eq 'pat' -and -not $env:DBT_ENV_SECRET_DATABRICKS_TOKEN) {
    $secureToken = Read-Host 'Token de Databricks (solo para esta sesion)' -AsSecureString
    $env:DBT_ENV_SECRET_DATABRICKS_TOKEN = [System.Net.NetworkCredential]::new('', $secureToken).Password
}
$dbtExecutable = Join-Path $PSScriptRoot '.venv\Scripts\dbt.exe'
if (-not (Test-Path -LiteralPath $dbtExecutable)) {
    throw 'Falta el entorno virtual. Ejecuta uv sync --locked y vuelve a intentarlo.'
}
Push-Location -LiteralPath $PSScriptRoot
try {
    & $dbtExecutable @dbtArguments --project-dir $PSScriptRoot --profiles-dir (Join-Path $PSScriptRoot 'config')
    $dbtExitCode = $LASTEXITCODE
} finally {
    Pop-Location
}
exit $dbtExitCode
