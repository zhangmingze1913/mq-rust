# Bootstrap a Linux test environment for MQ-rust on a Windows host.
#
# Why: the quality gate (fmt/clippy/test) needs a Linux toolchain. This script
# imports an Ubuntu base rootfs into WSL2 (no Store, no GUI) and installs the
# build dependencies + Rust toolchain inside it.
#
# Usage (elevated PowerShell):
#   powershell -ExecutionPolicy Bypass -File scripts/wsl-setup.ps1
#   powershell -ExecutionPolicy Bypass -File scripts/wsl-setup.ps1 -Distro Ubuntu -InstallRoot F:\wsl\Ubuntu
#
# After setup:
#   wsl -d Ubuntu -u root -- bash /mnt/f/DSH-code/mq-rust/scripts/wsl-verify.sh
param(
    [string]$Distro = "Ubuntu",
    [string]$InstallRoot = "F:\wsl\Ubuntu",
    [string]$RootfsUrl = "https://cdimage.ubuntu.com/ubuntu-base/releases/24.04/release/ubuntu-base-24.04.5-base-amd64.tar.gz",
    [string]$RustupMirror = "https://mirrors.tuna.tsinghua.edu.cn/rustup"
)

$ErrorActionPreference = "Stop"

if (-not (Get-Command wsl.exe -ErrorAction SilentlyContinue)) {
    throw "wsl.exe not found: enable WSL2 first (wsl --install --no-distribution)"
}

$env:WSL_UTF8 = "1"
$existing = (& wsl.exe -l -q) 2>$null
if ($existing -notcontains $Distro) {
    Write-Host "== importing $Distro into $InstallRoot =="
    $tarball = Join-Path $env:TEMP "ubuntu-base-amd64.tar.gz"
    if (-not (Test-Path $tarball)) {
        Write-Host "downloading $RootfsUrl"
        curl.exe -sL -o $tarball $RootfsUrl
    }
    New-Item -ItemType Directory -Force -Path (Split-Path -Parent $InstallRoot) | Out-Null
    & wsl.exe --import $Distro $InstallRoot $tarball --version 2
    if ($LASTEXITCODE -ne 0) { throw "wsl --import failed" }
} else {
    Write-Host "== $Distro already registered =="
}

$setup = @'
set -e
export DEBIAN_FRONTEND=noninteractive
export PATH=/root/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin
apt-get update -y
apt-get install -y build-essential curl git cmake perl pkg-config ca-certificates unzip tzdata
if [ ! -x /root/.cargo/bin/cargo ]; then
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs -o /tmp/rustup.sh
  sh /tmp/rustup.sh -y --profile minimal --default-toolchain stable
fi
export RUSTUP_DIST_SERVER="$1"
export RUSTUP_UPDATE_ROOT="$1/rustup"
rustup toolchain install stable --profile minimal --component rustfmt --component clippy
rustup default stable
rustc -V
cargo -V
gcc --version | head -1
cmake --version | head -1
'@
$setupPath = Join-Path $env:TEMP "mq-rust-setup.sh"
Set-Content -Path $setupPath -Value ($setup -replace "`r`n", "`n") -Encoding ascii
# Translate C:\Users\... to /mnt/c/Users/... so bash inside WSL can execute it.
$drive = $setupPath.Substring(0, 1).ToLower()
$wslSetupPath = "/mnt/$drive" + ($setupPath.Substring(1) -replace '\\', '/')
& wsl.exe -d $Distro -u root -- bash $wslSetupPath $RustupMirror
if ($LASTEXITCODE -ne 0) { throw "WSL toolchain setup failed" }

Write-Host ""
Write-Host "Environment ready. Verify with:"
Write-Host "  wsl -d $Distro -u root -- bash /mnt/f/DSH-code/mq-rust/scripts/wsl-verify.sh"
