<#
.SYNOPSIS
    Parses JUnit XML test results from gateway-api and billing-worker verification packages
    into a deterministic JSON snapshot for TC-001 ~ TC-070.
#>
param(
    [Parameter(Mandatory = $true)]
    [string]$OutputJsonPath
)

$ErrorActionPreference = "Stop"
$root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$xmlDirs = @(
    (Join-Path $root "gateway-api\build\test-results\test"),
    (Join-Path $root "billing-worker\build\test-results\test")
)

$results = @()
foreach ($dir in $xmlDirs) {
    if (!(Test-Path $dir)) { continue }
    $files = Get-ChildItem -Path $dir -Filter "TEST-*verification*.xml"
    foreach ($f in $files) {
        [xml]$doc = Get-Content $f.FullName -Raw
        foreach ($tc in $doc.testsuite.testcase) {
            $name = [string]$tc.name
            if ($name -match '^tc(\d{3})_') {
                $tcId = "TC-" + $Matches[1]
                $status = "PASS"
                $failureMsg = ""
                if ($tc.failure) {
                    $status = "FAIL"
                    $failureMsg = ([string]$tc.failure.message).Trim()
                    if ([string]::IsNullOrWhiteSpace($failureMsg)) {
                        $failureMsg = ([string]$tc.failure.'#text').Trim()
                    }
                    if ($failureMsg.Length -gt 400) { $failureMsg = $failureMsg.Substring(0, 400) }
                } elseif ($tc.skipped) {
                    $status = "SKIPPED"
                }
                $results += [PSCustomObject]@{
                    tc_id = $tcId
                    method = $name
                    class = [string]$tc.classname
                    status = $status
                    time_sec = [double]$tc.time
                    failure_message = $failureMsg
                }
            }
        }
    }
}

$sorted = $results | Sort-Object tc_id
$passCount = ($sorted | Where-Object { $_.status -eq "PASS" }).Count
$failCount = ($sorted | Where-Object { $_.status -eq "FAIL" }).Count
$skipCount = ($sorted | Where-Object { $_.status -eq "SKIPPED" }).Count

$outDir = Split-Path -Parent $OutputJsonPath
New-Item -ItemType Directory -Force -Path $outDir | Out-Null

$snapshot = [PSCustomObject]@{
    generated_at = (Get-Date).ToString("o")
    total = $sorted.Count
    passed = $passCount
    failed = $failCount
    skipped = $skipCount
    cases = $sorted
}

$snapshot | ConvertTo-Json -Depth 6 | Set-Content -Path $OutputJsonPath -Encoding UTF8
Write-Host ("TIER1_SNAPSHOT total={0} passed={1} failed={2} skipped={3} -> {4}" -f $sorted.Count, $passCount, $failCount, $skipCount, $OutputJsonPath)
if ($failCount -gt 0) {
    Write-Host "=== FAILED CASES ==="
    foreach ($fc in ($sorted | Where-Object { $_.status -eq "FAIL" })) {
        Write-Host ("{0} ({1}): {2}" -f $fc.tc_id, $fc.method, $fc.failure_message)
    }
}
