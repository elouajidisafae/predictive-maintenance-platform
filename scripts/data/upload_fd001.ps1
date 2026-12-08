[CmdletBinding()]
param(
    [string]$InputDir = 'data/staging'
)

$ErrorActionPreference = 'Stop'
$hdfsDir = '/data/raw/cmapss/fd001'
$fileNames = 'train_FD001.csv', 'test_FD001.csv', 'RUL_FD001.csv'

function Invoke-Compose {
    param([string[]]$DockerArguments)

    & docker compose @DockerArguments
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose failed (exit code $LASTEXITCODE): $($DockerArguments -join ' ')"
    }
}

$files = foreach ($name in $fileNames) {
    $file = Get-Item -LiteralPath (Join-Path $InputDir $name)
    if ($file.PSIsContainer -or $file.Length -eq 0) {
        throw "Expected a non-empty CSV file: $($file.FullName)"
    }
    $file
}

Invoke-Compose @('exec', '-T', 'namenode', 'timeout', '75', 'hdfs', 'dfsadmin', '-safemode', 'wait')
$tempDir = Invoke-Compose @('exec', '-T', 'namenode', 'mktemp', '-d', '/tmp/fd001-upload.XXXXXXXX')
if ($tempDir -notmatch '^/tmp/fd001-upload\.[A-Za-z0-9]+$') {
    throw 'Could not determine the temporary upload directory.'
}

try {
    foreach ($file in $files) {
        $target = "$tempDir/$($file.Name)"
        Invoke-Compose @('cp', $file.FullName, "namenode:${target}")
        Invoke-Compose @('exec', '-T', '-u', 'root', 'namenode', 'chmod', '0644', $target)
    }

    Invoke-Compose @('exec', '-T', 'namenode', 'hdfs', 'dfs', '-mkdir', '-p', $hdfsDir)

    foreach ($file in $files) {
        $remote = "$hdfsDir/$($file.Name)"
        Invoke-Compose @('exec', '-T', 'namenode', 'hdfs', 'dfs', '-put', '-f', "$tempDir/$($file.Name)", $remote)
        $expectedHash = (Get-FileHash -Algorithm SHA256 -LiteralPath $file.FullName).Hash
        $hashLine = Invoke-Compose @(
            'exec', '-T', 'namenode', 'bash', '-o', 'pipefail', '-c',
            'hdfs dfs -cat $1 | sha256sum', '_', $remote
        )
        $actualHash = ($hashLine -split '\s+')[0]
        if ($actualHash -ne $expectedHash) {
            throw "SHA-256 mismatch: $remote"
        }
        Write-Output "Verified $remote (SHA-256)"
    }
} finally {
    & docker compose exec -T namenode rm -rf -- $tempDir
    if ($LASTEXITCODE -ne 0) {
        Write-Warning "Could not remove container directory $tempDir"
    }
}

Write-Output 'FD001 HDFS upload completed.'
