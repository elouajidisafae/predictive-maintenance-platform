[CmdletBinding()]
param(
    [ValidateSet('FD001', 'FD002', 'FD003', 'FD004')]
    [string]$Dataset = 'FD001'
)

$ErrorActionPreference = 'Stop'
$definition = Get-Content -Raw -LiteralPath (Join-Path $PSScriptRoot 'create_fd001_tables.sql')
$definition.Replace('fd001', $Dataset.ToLowerInvariant()) |
    docker compose exec -T hive-server beeline -u jdbc:hive2://localhost:10000/default -n hive -f /dev/stdin

if ($LASTEXITCODE -ne 0) {
    throw "Hive table registration failed for $Dataset (exit code $LASTEXITCODE)."
}
