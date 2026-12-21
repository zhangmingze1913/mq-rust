# Release consistency checks for MQ-rust docs and distribution.
#
# Usage:
#   powershell -ExecutionPolicy Bypass -File scripts/check-docs.ps1
#   powershell -ExecutionPolicy Bypass -File scripts/check-docs.ps1 -SkipDist   # no dist/ yet (fresh clone / no Windows toolchain)
param(
    [string]$Root = (Split-Path -Parent $PSScriptRoot),
    [int]$ExpectedTests = 471,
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
    $zip = Join-Path $Root "dist\mq-rust-2.19.127-win64.zip"
    if (-not (Test-Path $zip)) {
        $errors.Add("distribution zip missing (dist/mq-rust-2.19.127-win64.zip); build it or pass -SkipDist")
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

# Code/document consistency checks: active architecture and comparison docs
# must describe the current implementation, not a previous release snapshot.
$cargo = Get-Content (Join-Path $Root "Cargo.toml") -Raw -Encoding UTF8
$version = $null
if ($cargo -match '(?m)^version\s*=\s*"([^"]+)"') {
    $version = $Matches[1]
    foreach ($pair in @(@("README", $readme), @("20", $doc20))) {
        if ($pair[1] -notmatch [regex]::Escape($version)) {
            $errors.Add("$($pair[0]) does not mention current version $version")
        }
    }
    $release = Get-ChildItem (Join-Path $Root "docs") -Filter "*-$version-*.md" |
        Select-Object -First 1
    if (-not $release) {
        $errors.Add("missing release notes for current version $version")
    }
} else {
    $errors.Add("cannot read package version from Cargo.toml")
}

$doc114 = Read-Doc "114-*.md"
$doc116 = Read-Doc "116-*.md"
$doc187 = Read-Doc "187-*.md"
$doc195 = Read-Doc "195-*.md"
$doc196 = Read-Doc "196-*.md"
if ($doc114 -notmatch 'official-5\.5\.1-report\.jsonl') {
    $errors.Add("docs/114 does not reference official-5.5.1-report.jsonl")
}
if ($doc116 -notmatch "$ExpectedTests passed") {
    $errors.Add("docs/116 does not mention $ExpectedTests passed")
}
if ($doc116 -match '## 4\. \u5c1a\u672a\u5bf9\u9f50') {
    $errors.Add("docs/116 still has the stale 'not-yet-aligned' section title")
}
foreach ($pair in @(
    @("187", $doc187),
    @("195", $doc195),
    @("196", $doc196)
)) {
    $blocks = ([regex]::Matches($pair[1], '```mermaid')).Count
    if ($blocks -ne 26) {
        $errors.Add("docs/$($pair[0]) has $blocks Mermaid diagrams (expected 26)")
    }
}
if ($doc195 -match '\+ queue_nums' -or $doc196 -match '(?<!topic_)queue_nums/FIFO') {
    $errors.Add("docs/195 or docs/196 still describes broker-global queue_nums")
}
if ($doc195 -notmatch 'topic_queue_nums' -or $doc196 -notmatch 'topic_queue_nums') {
    $errors.Add("docs/195 or docs/196 does not mention per-topic topic_queue_nums")
}
if ($doc187 -notmatch '\u5269\u4f59\u8bf4\u660e') {
    $errors.Add("docs/187 does not use the current residual-notes title")
}
$doc36 = Read-Doc "36-*.md"
if ($doc36 -notmatch "$ExpectedTests passed") {
    $errors.Add("docs/36 does not mention $ExpectedTests passed")
}
if ($doc36 -match '458 passed') {
    $errors.Add("docs/36 still contains the stale 458 passed baseline")
}
$docMap = Get-Content (Join-Path $Root "docs\README.md") -Raw -Encoding UTF8
if ($version -and $docMap -notmatch [regex]::Escape($version)) {
    $errors.Add("docs/README.md does not mention current version $version")
}
if ($docMap -notmatch '\u5f53\u524d\u4e8b\u5b9e\u6e90') {
    $errors.Add("docs/README.md does not state the current-facts policy")
}
if ($doc33 -notmatch '\u5feb\u7167\u8bf4\u660e') {
    $errors.Add("docs/33 does not carry the historical snapshot note")
}

if ($errors.Count -gt 0) {
    $errors | ForEach-Object { Write-Host "FAIL: $_" }
    exit 1
}
Write-Host "docs consistency: OK (tests=$ExpectedTests, round=$latestRound, dist=$(-not $SkipDist))"
