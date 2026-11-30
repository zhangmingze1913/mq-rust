# Run a Kiri full-link benchmark after waiting for a healthy 3-broker cluster.
#
# Usage (from Windows PowerShell):
#   powershell -ExecutionPolicy Bypass -File scripts/run-kiri-bench.ps1 -Seconds 60
#
# The script assumes the mq-rust:latest and mq-rust-test:latest images exist in
# Kiri and that `start-kiri.sh` exists on the host at H:\mq\start-kiri.sh.

param(
    [string]$Topic = "KIRI_BENCH",
    [int]$Seconds = 60,
    [int]$Batch = 256,
    [int]$Producers = 2,
    [int]$Consumers = 4,
    [int]$TimeoutSeconds = 30
)

$ErrorActionPreference = "Stop"
$dockerHost = "unix:///var/lib/kiri-daemon/.kiri/run/docker.sock"

function Invoke-Kiri([string]$Command) {
    wsl -d kiri -- sh -c "export DOCKER_HOST=$dockerHost; $Command"
}

Write-Host "== removing stale benchmark containers =="
Invoke-Kiri "docker ps -q --filter ancestor=mq-rust-test:latest | xargs -r docker rm -f >/dev/null 2>&1 || true"

$images = Invoke-Kiri "docker images --format '{{.Repository}}:{{.Tag}}'"
if ($images -notmatch "mq-rust-test:latest") {
    Write-Host "== building mq-rust-test:latest =="
    Invoke-Kiri "cd /mnt/h/mq/k8stest && docker build -t mq-rust-test:latest ."
}

Write-Host "== restarting 3 brokers =="
wsl -d kiri -- sh /mnt/h/mq/start-kiri.sh | Select-Object -Last 3

Write-Host "== resolving namesrv address (avoid host fake-ip DNS) =="
$nsIp = (Invoke-Kiri "docker inspect mq-ns --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}'").Trim()
$hostArg = if ($nsIp) { "--add-host mq-ns:$nsIp" } else { "" }
Write-Host "namesrv ip: $nsIp"

Write-Host "== waiting for smoke (up to ${TimeoutSeconds}x2s) =="
$ready = $false
for ($i = 0; $i -lt $TimeoutSeconds; $i++) {
    Start-Sleep -Seconds 2
    $result = Invoke-Kiri "docker run --rm --network mqnet $hostArg mq-rust-test:latest mq-ns:9877 SMOKE_$i 2>&1 | tail -1"
    if ($result -match "RESULT received=15") {
        $ready = $true
        break
    }
}
if (-not $ready) {
    Write-Host "== smoke failed; diagnostics =="
    Invoke-Kiri "docker ps --format '{{.Names}} {{.Status}}' | head -10"
    Invoke-Kiri "docker logs --tail 8 mq-broker-1 2>&1 | tail -8"
    Invoke-Kiri "docker ps -q --filter ancestor=mq-rust-test:latest | xargs -r docker rm -f >/dev/null 2>&1 || true"
    throw "broker cluster did not become ready within $TimeoutSeconds seconds"
}

Write-Host "== running full link: producers=$Producers consumers=$Consumers batch=$Batch seconds=$Seconds =="
$result = Invoke-Kiri "docker run --rm --network mqnet $hostArg -v /mnt/h/mq/k8stest/out:/app/extra --entrypoint java mq-rust-test:latest -cp '/app/extra:/app/out:/app/lib/*' MqRustFullLink mq-ns:9877 $Topic $Producers $Consumers $Seconds $Batch 3000 2>&1 | tail -2"
$result
