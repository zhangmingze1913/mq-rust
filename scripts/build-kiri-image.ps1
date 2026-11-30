# Build mq-rust:latest inside Kiri, falling back to the legacy Docker builder
# when BuildKit's gRPC/pipe path fails (a recurring Kiri issue).

param(
    [string]$Context = "/mnt/h/mq/mq-rust",
    [string]$Dockerfile = "deploy/Dockerfile",
    [string]$Tag = "mq-rust:latest"
)

$ErrorActionPreference = "Stop"
$dockerHost = "unix:///var/lib/kiri-daemon/.kiri/run/docker.sock"

function Invoke-Build([string]$BuildKit) {
    wsl -d kiri -- sh -c "export DOCKER_HOST=$dockerHost; export DOCKER_BUILDKIT=$BuildKit; cd $Context && docker build -f $Dockerfile -t $Tag . >/tmp/mq-rust-build-$BuildKit.log 2>&1; echo BUILD=$?"
}

Write-Host "== BuildKit build =="
$result = Invoke-Build "1"
if ($result -match "BUILD=0") {
    Write-Host "BuildKit build succeeded"
    exit 0
}

Write-Host "== BuildKit failed; retrying with legacy builder =="
$result = Invoke-Build "0"
if ($result -match "BUILD=0") {
    Write-Host "Legacy build succeeded"
    exit 0
}

Write-Host "both builders failed; see /tmp/mq-rust-build-1.log and /tmp/mq-rust-build-0.log"
exit 1
