# Round helper: verify, then commit and push to GitHub.
#
# Contract (per project objective): every code change is tested before it is
# committed, and every tested change is pushed automatically.
#
# Usage:
#   powershell -ExecutionPolicy Bypass -File scripts/round-commit.ps1 -Message "fix: ..." 
#   powershell -ExecutionPolicy Bypass -File scripts/round-commit.ps1 -Message "docs: ..." -SkipVerify
#
# -SkipVerify exists only for documentation-only changes; code changes must run
# the full gate (fmt + clippy + cargo test) through WSL.
param(
    [Parameter(Mandatory = $true)][string]$Message,
    [string]$Distro = "Ubuntu",
    [string]$Branch = "main",
    [switch]$SkipVerify
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot

# Git is not on PATH on this host by default.
if (-not (Get-Command git -ErrorAction SilentlyContinue)) {
    foreach ($candidate in @("D:\soft\git\cmd", "C:\Program Files\Git\cmd")) {
        if (Test-Path (Join-Path $candidate "git.exe")) {
            $env:PATH = "$candidate;$env:PATH"
            break
        }
    }
}
if (-not (Get-Command git -ErrorAction SilentlyContinue)) { throw "git not found" }

Push-Location $root
try {
    if (-not $SkipVerify) {
        $verify = "/mnt/$($root.Substring(0,1).ToLower())" + ($root.Substring(1) -replace '\\', '/') + "/scripts/wsl-verify.sh"
        Write-Host "== verify in WSL =="
        & wsl.exe -d $Distro -u root -- bash $verify
        if ($LASTEXITCODE -ne 0) { throw "quality gate failed: nothing committed" }
    } else {
        Write-Host "== verify skipped (docs-only change) =="
    }

    & git add -A
    $staged = & git diff --cached --name-only
    if (-not $staged) {
        Write-Host "nothing to commit"
        return
    }
    & git commit -m $Message
    if ($LASTEXITCODE -ne 0) { throw "git commit failed" }

    # github.com:443 is intermittently unreachable from this host (DNS poisoning
    # plus resets); retry a few times before giving up. Credentials come from
    # Git Credential Manager.
    $pushed = $false
    for ($attempt = 1; $attempt -le 3; $attempt++) {
        & git push origin $Branch
        if ($LASTEXITCODE -eq 0) { $pushed = $true; break }
        Write-Host "push attempt $attempt failed; retrying in 5s"
        Start-Sleep -Seconds 5
    }
    if (-not $pushed) { throw "git push failed after 3 attempts (check github.com reachability)" }
    Write-Host "pushed: $Message"
    & git log -1 --oneline
} finally {
    Pop-Location
}
