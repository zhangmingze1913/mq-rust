# Release consistency checks for MQ-rust docs and distribution.
#
# Usage:
#   powershell -ExecutionPolicy Bypass -File scripts/check-docs.ps1
#   powershell -ExecutionPolicy Bypass -File scripts/check-docs.ps1 -SkipDist   # no dist/ yet (fresh clone / no Windows toolchain)
param(
    [string]$Root = (Split-Path -Parent $PSScriptRoot),
    [int]$ExpectedTests = 407,
    [switch]$SkipDist
)

$ErrorActionPreference = "Stop"
$errors = New-Object System.Collections.Generic.List[string]

function Read-Doc([string]$pattern) {
    $file = Get-ChildItem (Join-Path $Root "docs") -Filter $pattern | Select-Object -First 1
    if (-not $file) { throw "missing doc $pattern" }
    return Get-Content $file.FullName -Raw -Encoding UTF8
}

$readme = Get-Content (Join-Path $Root "README.md") -Raw -Encoding UTF8
$doc20 = Read-Doc "20-*.md"
$doc33 = Read-Doc "33-*.md"
$changelog = Get-Content (Join-Path $Root "CHANGELOG.md") -Raw -Encoding UTF8

# The current quality gate lives in README / 20 / 33 / CHANGELOG. Documents 15
# and 16 are historical acceptance reports and keep their original numbers.
foreach ($pair in @(
    @("README", $readme),
    @("20", $doc20),
    @("33", $doc33),
    @("CHANGELOG", $changelog)
)) {
    if ($pair[1] -notmatch "$ExpectedTests") {
        $errors.Add("$($pair[0]) does not mention $ExpectedTests tests")
    }
}

$latestRound = "R1002"
foreach ($pair in @(@("README", $readme), @("20", $doc20))) {
    if ($pair[1] -notmatch $latestRound) {
        $errors.Add("$($pair[0]) does not mention $latestRound")
    }
}

if (-not $SkipDist) {
    $zip = Join-Path $Root "dist\mq-rust-2.0.0-alpha.1-win64.zip"
    if (-not (Test-Path $zip)) {
        $errors.Add("distribution zip missing (dist/mq-rust-2.0.0-alpha.1-win64.zip); build it or pass -SkipDist")
    } else {
        $hash = (Get-FileHash $zip -Algorithm SHA256).Hash
        $doc21 = Read-Doc "21-*.md"
        foreach ($pair in @(@("20", $doc20), @("21", $doc21))) {
            if ($pair[1] -notmatch $hash) {
                $errors.Add("$($pair[0]) SHA256 does not match $hash")
            }
        }
    }
}

$mdFiles = @(Get-ChildItem (Join-Path $Root "docs") -Recurse -Filter *.md)
$mdFiles += Get-Item (Join-Path $Root "README.md")
$mdFiles += Get-Item (Join-Path $Root "CHANGELOG.md")
foreach ($file in $mdFiles) {
    $text = Get-Content $file.FullName -Raw -Encoding UTF8
    foreach ($match in [regex]::Matches($text, '\]\(([^)]+)\)')) {
        $target = $match.Groups[1].Value.Trim()
        if ($target -match '^(https?://|#|mailto:)') { continue }
        $target = $target.Split('#')[0]
        if (-not $target) { continue }
        $resolved = Join-Path $file.DirectoryName $target
        if (-not (Test-Path $resolved)) {
            $errors.Add("broken link in $($file.Name): $target")
        }
    }
}

if ($errors.Count -gt 0) {
    $errors | ForEach-Object { Write-Host "FAIL: $_" }
    exit 1
}
Write-Host "docs consistency: OK (tests=$ExpectedTests, round=$latestRound, dist=$(-not $SkipDist))"
