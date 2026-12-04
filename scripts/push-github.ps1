# Push to GitHub while the network intermittently resets github.com:443.
#
# This host sees "Failed to connect" / "Empty reply from server" for
# github.com:443 (DNS poisoning + resets). The script rotates candidate IPs,
# pins the reachable one in hosts, and retries with HTTP/1.1.
#
# Usage: powershell -ExecutionPolicy Bypass -File scripts/push-github.ps1 [-Branch main] [-Attempts 8]
param(
    [string]$Branch = "main",
    [int]$Attempts = 8,
    [string[]]$Candidates = @("20.205.243.166", "140.82.112.4", "140.82.113.4", "140.82.114.4", "20.27.177.113")
)

$ErrorActionPreference = "Continue"
$root = Split-Path -Parent $PSScriptRoot
if (-not (Get-Command git -ErrorAction SilentlyContinue)) {
    foreach ($c in @("D:\soft\git\cmd", "C:\Program Files\Git\cmd")) {
        if (Test-Path (Join-Path $c "git.exe")) { $env:PATH = "$c;$env:PATH"; break }
    }
}
$hosts = Join-Path $env:SystemRoot "System32\drivers\etc\hosts"

function Set-GithubHost([string]$ip) {
    attrib -R $hosts 2>$null
    $lines = Get-Content $hosts | Where-Object { $_ -notmatch 'github\.com\s*$' }
    $lines += "$ip github.com"
    [System.IO.File]::WriteAllLines($hosts, [string[]]$lines, [System.Text.Encoding]::ASCII)
    ipconfig /flushdns 2>$null | Out-Null
}

Push-Location $root
try {
    for ($attempt = 1; $attempt -le $Attempts; $attempt++) {
        $ip = $Candidates[($attempt - 1) % $Candidates.Count]
        $code = (& curl.exe -s -o NUL -w "%{http_code}" --max-time 6 --resolve "github.com:443:$ip" https://github.com 2>$null)
        if ($code -ne "200") {
            Write-Host "attempt $attempt : $ip unreachable (HTTP $code)"
            continue
        }
        Set-GithubHost $ip
        Write-Host "attempt $attempt : pinned $ip, pushing"
        & git -c http.version=HTTP/1.1 push origin $Branch
        if ($LASTEXITCODE -eq 0) {
            Write-Host "PUSHED with $ip"
            & git log -1 --oneline
            exit 0
        }
        Start-Sleep -Seconds 5
    }
    Write-Host "push failed after $Attempts attempts"
    exit 1
} finally {
    Pop-Location
}
