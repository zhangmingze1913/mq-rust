param(
    [string]$Version = "2.1.0-alpha.1"
)

$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
$DistRoot = Join-Path $Root "dist"
$Name = "mq-rust-$Version-win64"
$Out = Join-Path $DistRoot $Name

if (Test-Path $Out) { Remove-Item -Recurse -Force $Out }
New-Item -ItemType Directory -Force -Path $Out | Out-Null

Push-Location $Root
try {
    & cargo build --release -p mq-broker -p mq-namesrv -p mq-tc
    if ($LASTEXITCODE -ne 0) { throw "cargo build failed" }
} finally {
    Pop-Location
}

foreach ($exe in @("mq-broker.exe", "mq-namesrv.exe", "mq-tc.exe")) {
    Copy-Item (Join-Path $Root "target\release\$exe") (Join-Path $Out $exe)
}

# Entry points and the current delivery set. Historical 0.9 documents are
# intentionally not shipped; they remain in docs/ for traceability.
$docs = @(
    "docs\README.md",
    "docs\20-交付索引.md",
    "docs\32-1.0-checklist.md",
    "docs\36-最终验收审计.md",
    "docs\61-1.0-交付说明.md",
    "docs\62-发布与交付流程.md",
    "docs\17-运维手册.md",
    "docs\60-核心代码导读.md"
)
Copy-Item (Join-Path $Root "README.md") $Out
Copy-Item (Join-Path $Root "README.en.md") $Out
Copy-Item (Join-Path $Root "CHANGELOG.md") $Out
foreach ($doc in $docs) {
    $source = Join-Path $Root $doc
    if (Test-Path $source) { Copy-Item $source $Out }
}
if (Test-Path (Join-Path $Root "LICENSE")) {
    Copy-Item (Join-Path $Root "LICENSE") $Out
}
Copy-Item (Join-Path $Root "deploy") (Join-Path $Out "deploy") -Recurse

$VersionText = @"
MQ-rust $Version (win64)
Built: $(Get-Date -Format o)
Protocol: RocketMQ 4.9.8 Remoting + 5.x gRPC
Specs: docs/61-1.0-交付说明.md
Verification: 361 tests; quick acceptance; 4.9.8 matrix 38/38; 5.x matrix 7/7
"@
Set-Content -Path (Join-Path $Out "VERSION.txt") -Value $VersionText -Encoding UTF8

$hashes = Get-ChildItem $Out -File | Where-Object { $_.Name -ne "SHA256SUMS" } | ForEach-Object {
    $h = (Get-FileHash $_.FullName -Algorithm SHA256).Hash.ToLower()
    "$h  $($_.Name)"
}
Set-Content -Path (Join-Path $Out "SHA256SUMS") -Value $hashes -Encoding UTF8

$Zip = Join-Path $DistRoot "$Name.zip"
if (Test-Path $Zip) { Remove-Item -Force $Zip }
Compress-Archive -Path (Join-Path $Out "*") -DestinationPath $Zip
Write-Host "dist: $Out"
Write-Host "zip:  $Zip"
