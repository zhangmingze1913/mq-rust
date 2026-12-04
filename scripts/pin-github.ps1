# Pin github.com to a reachable IP (this host's DNS is poisoned for github.com).
#
# Background: `github.com` sometimes resolves to bogus addresses such as
# 57.155.223.240, which makes `git push` fail with "Could not connect". The
# workaround pins one verified IP in the hosts file.
#
# Usage:
#   powershell -ExecutionPolicy Bypass -File scripts/pin-github.ps1
#   powershell -ExecutionPolicy Bypass -File scripts/pin-github.ps1 -CheckOnly
param(
    [string[]]$Candidates = @("140.82.112.4", "140.82.113.4", "140.82.114.4", "20.27.177.113", "140.82.121.4", "20.205.243.166"),
    [switch]$CheckOnly
)

$ErrorActionPreference = "Stop"
$hosts = Join-Path $env:SystemRoot "System32\drivers\etc\hosts"

$chosen = $null
foreach ($ip in $Candidates) {
    $code = (& curl.exe -s -o NUL -w "%{http_code}" --max-time 8 --resolve "github.com:443:$ip" https://github.com 2>$null)
    Write-Host "$ip -> HTTP $code"
    if ($code -eq "200") { $chosen = $ip; break }
}
if (-not $chosen) { throw "no reachable github.com IP among: $($Candidates -join ', ')" }
Write-Host "reachable: $chosen"
if ($CheckOnly) { return }

if (-not (Test-Path "$hosts.bak-dsh")) { Copy-Item $hosts "$hosts.bak-dsh" -Force }
$lines = Get-Content $hosts | Where-Object { $_ -notmatch '\sgithub\.com\s*$' }
$lines += "$chosen github.com"
Set-Content -Path $hosts -Value $lines -Encoding ascii
ipconfig /flushdns | Out-Null
Write-Host "hosts pinned: $chosen github.com"
