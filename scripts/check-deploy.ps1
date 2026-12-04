# Static deployment checks that do not need a cluster or kubeconform.
#
# Usage: powershell -ExecutionPolicy Bypass -File scripts/check-deploy.ps1
param(
    [string]$Root = (Split-Path -Parent $PSScriptRoot)
)

$ErrorActionPreference = "Stop"
$errors = New-Object System.Collections.Generic.List[string]

# 1. The runtime image must ship bash: scale-raft.sh and several runbooks use it.
$dockerfile = Get-Content (Join-Path $Root "deploy/Dockerfile") -Raw
if ($dockerfile -notmatch "apt-get install[^\r\n]*\bbash\b") {
    $errors.Add("Dockerfile runtime stage does not install bash")
}

# 2. Readiness probes must hit /ready (a fenced broker returns 503); liveness
#    stays on /health so a fenced process is not restarted.
$manifests = Get-ChildItem (Join-Path $Root "deploy/k8s") -Filter *.yaml
foreach ($file in $manifests) {
    $text = Get-Content $file.FullName -Raw
    $readiness = [regex]::Matches($text, '(?ms)readinessProbe:.*?(?=livenessProbe:|volumeMounts:|resources:|$)')
    foreach ($match in $readiness) {
        if ($match.Value -match 'httpGet') {
            if ($match.Value -notmatch 'path:\s*/ready') {
                $errors.Add("$($file.Name): readinessProbe must use /ready")
            }
        }
    }
    $liveness = [regex]::Matches($text, '(?ms)livenessProbe:.*?(?=volumeMounts:|resources:|$)')
    foreach ($match in $liveness) {
        if ($match.Value -match 'httpGet' -and $match.Value -notmatch 'path:\s*/health') {
            $errors.Add("$($file.Name): livenessProbe must keep /health")
        }
    }
}

# 3. Raft manifests must wire the controller/lease path, otherwise failover
#    silently falls back to the static route.
$raftManifests = @(
    "deploy/k8s/raft3.yaml",
    "deploy/k8s/raft4.yaml",
    "deploy/k8s/raft3-dynamic.yaml",
    "deploy/k8s/raft4-multi.yaml",
    "deploy/k8s/full-link-k3s.yaml"
)
foreach ($rel in $raftManifests) {
    $path = Join-Path $Root $rel
    if (-not (Test-Path $path)) {
        $errors.Add("missing raft manifest $rel")
        continue
    }
    $text = Get-Content $path -Raw
    foreach ($required in @("--leader-lease", "--namesrv-admin", "--raft-peers")) {
        if ($text -notmatch [regex]::Escape($required)) {
            $errors.Add("$rel does not pass $required")
        }
    }
}

if ($errors.Count -gt 0) {
    $errors | ForEach-Object { Write-Host "FAIL: $_" }
    exit 1
}
Write-Host "deploy checks: OK"
