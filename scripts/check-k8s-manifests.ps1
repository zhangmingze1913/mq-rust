$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
$tool = if ($env:KUBECONFORM) { $env:KUBECONFORM } else { 'kubeconform' }
$files = @(
    'mq-rust.yaml',
    'raft3.yaml',
    'raft4.yaml',
    'raft4-multi.yaml',
    'raft3-dynamic.yaml',
    'full-link-k3s.yaml'
) | ForEach-Object { Join-Path $root "deploy/k8s/$_" }
& $tool -strict -summary @files
exit $LASTEXITCODE
