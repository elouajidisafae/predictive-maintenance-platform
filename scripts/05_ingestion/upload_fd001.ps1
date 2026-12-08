[CmdletBinding()]
param(
    [string]$InputDir = 'data/staging',
    [ValidateSet('FD001', 'FD002', 'FD003', 'FD004')]
    [string]$Dataset = 'FD001'
)

$ErrorActionPreference = 'Stop'
$Dataset = $Dataset.ToUpperInvariant()
$datasetPath = $Dataset.ToLowerInvariant()
$hdfsDir = "/data/raw/cmapss/$datasetPath"
$fileDirectories = [ordered]@{
    "train_${Dataset}.csv" = 'train'
    "test_${Dataset}.csv" = 'test'
    "RUL_${Dataset}.csv" = 'rul'
}

function Invoke-Compose {
    param([string[]]$DockerArguments)

    & docker compose @DockerArguments
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose failed (exit code $LASTEXITCODE): $($DockerArguments -join ' ')"
    }
}

$files = foreach ($name in $fileDirectories.Keys) {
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
        $expectedHash = (Get-FileHash -Algorithm SHA256 -LiteralPath $file.FullName).Hash
        $copiedHash = Invoke-Compose @('exec', '-T', 'namenode', 'sha256sum', $target)
        if (($copiedHash -split '\s+')[0] -ne $expectedHash) {
            throw "SHA-256 mismatch after container copy: $($file.Name)"
        }

        Invoke-Compose @(
            'exec', '-T', 'namenode', 'bash', '-ec',
            'tail -n +2 -- $1 > $2', '_', $target, "$target.data"
        )
    }

    foreach ($file in $files) {
        $remoteDir = "$hdfsDir/$($fileDirectories[$file.Name])"
        $remote = "$remoteDir/$($file.Name)"
        Invoke-Compose @('exec', '-T', 'namenode', 'hdfs', 'dfs', '-mkdir', '-p', $remoteDir)
        $payload = "$tempDir/$($file.Name).data"
        $payloadHash = Invoke-Compose @('exec', '-T', 'namenode', 'sha256sum', $payload)
        Invoke-Compose @('exec', '-T', 'namenode', 'hdfs', 'dfs', '-put', '-f', $payload, $remote)
        $hashLine = Invoke-Compose @(
            'exec', '-T', 'namenode', 'bash', '-o', 'pipefail', '-c',
            'hdfs dfs -cat $1 | sha256sum', '_', $remote
        )
        $actualHash = ($hashLine -split '\s+')[0]
        if ($actualHash -ne ($payloadHash -split '\s+')[0]) {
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

Write-Output "$Dataset HDFS upload completed."
