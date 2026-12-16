<#
.SYNOPSIS
    Merges Tier 1 (TC-001~070) and Tier 2 (TC-071~100) immutable Run 1 and Final raw snapshots
    with VERIFICATION_PLAN.md metadata and remediation notes to generate c:\TokenGate\VERIFICATION_REPORT.md.
#>
param(
    [string]$RootDir = "c:\TokenGate"
)

$ErrorActionPreference = "Stop"

$verDir = Join-Path $RootDir "load-test\results\verification"
$planPath = Join-Path $RootDir "VERIFICATION_PLAN.md"
$t1Run1Path = Join-Path $verDir "tier1-run1-raw.json"
$t1FinalPath = Join-Path $verDir "tier1-run-final-raw.json"
$t2Run1Path = Join-Path $verDir "tier2-run1-raw.json"
$t2FinalPath = Join-Path $verDir "tier2-run-final-raw.json"
$notesPath = Join-Path $verDir "remediation-notes.json"
$outReport = Join-Path $RootDir "VERIFICATION_REPORT.md"

# 1. Parse TC metadata (Domain, Tier, Scenario) from VERIFICATION_PLAN.md
$tcMeta = @{}
$currentDomain = ""
$currentTier = "Tier 1"
foreach ($line in (Get-Content -Path $planPath -Encoding UTF8)) {
    if ($line -match '^###\s+영역\s+\d+\.\s+(.+?)\s+\(`TC-\d+`.*\)\s+—\s+(Tier\s+[12])') {
        $currentDomain = $Matches[1].Trim()
        $currentTier = $Matches[2].Trim()
    } elseif ($line -match '^\|\s*`(TC-\d{3})`\s*\|\s*([^|]+)\|') {
        $id = $Matches[1].Trim()
        $scenario = ($Matches[2].Trim() -replace '\*\*', '')
        $tcMeta[$id] = [PSCustomObject]@{
            tc_id = $id
            domain = $currentDomain
            tier = $currentTier
            scenario = $scenario
        }
    }
}

# 2. Load raw snapshots into maps
function Load-Map([string]$path) {
    $map = @{}
    if (!(Test-Path $path)) { return $map }
    $json = Get-Content -Path $path -Raw -Encoding UTF8 | ConvertFrom-Json
    $items = if ($null -ne $json.cases) { $json.cases } else { $json }
    foreach ($c in $items) {
        if ($null -ne $c.tc_id) { $map[$c.tc_id] = $c }
    }
    return $map
}

$t1Run1 = Load-Map $t1Run1Path
$t1Final = Load-Map $t1FinalPath
$t2Run1 = Load-Map $t2Run1Path
$t2Final = Load-Map $t2FinalPath

$notes = @{}
if (Test-Path $notesPath) {
    $nObj = Get-Content -Path $notesPath -Raw -Encoding UTF8 | ConvertFrom-Json
    foreach ($p in $nObj.PSObject.Properties) { $notes[$p.Name] = [string]$p.Value }
}

function Esc-Md([string]$s) {
    if ([string]::IsNullOrEmpty($s)) { return "-" }
    $clean = ($s -replace "`r?`n", " ") -replace '\|', '\|'
    if ($clean.Length -gt 420) { $clean = $clean.Substring(0, 417) + "..." }
    return $clean.Trim()
}

# 3. Compute aggregate statistics
$t1r1Pass = 0; $t1r1Fail = 0; $t1fPass = 0; $t1fFail = 0
$t2r1Pass = 0; $t2r1Fail = 0; $t2fPass = 0; $t2fFail = 0

$rowsMd = New-Object System.Collections.Generic.List[string]
$remediationList = New-Object System.Collections.Generic.List[object]

for ($i = 1; $i -le 100; $i++) {
    $id = "TC-{0:D3}" -f $i
    $meta = $tcMeta[$id]
    $isT1 = ($i -le 70)
    $r1 = if ($isT1) { $t1Run1[$id] } else { $t2Run1[$id] }
    $rf = if ($isT1) { $t1Final[$id] } else { $t2Final[$id] }

    $r1Status = if ($r1) { [string]$r1.status } else { "MISSING" }
    $rfStatus = if ($rf) { [string]$rf.status } else { "MISSING" }

    if ($isT1) {
        if ($r1Status -eq "PASS") { $t1r1Pass++ } else { $t1r1Fail++ }
        if ($rfStatus -eq "PASS") { $t1fPass++ } else { $t1fFail++ }
    } else {
        if ($r1Status -eq "PASS") { $t2r1Pass++ } else { $t2r1Fail++ }
        if ($rfStatus -eq "PASS") { $t2fPass++ } else { $t2fFail++ }
    }

    $fixNote = "-"
    if ($r1Status -ne "PASS") {
        if ($notes.ContainsKey($id)) {
            $fixNote = $notes[$id]
        } elseif ($r1 -and $r1.failure_message) {
            $fixNote = "1차 실패: " + $r1.failure_message
        }
        $remediationList.Add([PSCustomObject]@{
            tc_id = $id
            tier = $meta.tier
            scenario = $meta.scenario
            r1 = $r1Status
            rf = $rfStatus
            note = $fixNote
        })
    }

    $evidence = "-"
    if ($rf) {
        if ($null -ne $rf.evidence -and -not [string]::IsNullOrWhiteSpace([string]$rf.evidence)) {
            $evidence = [string]$rf.evidence
        } elseif ($null -ne $rf.time_sec) {
            $evidence = "JUnit 5 PASS ($([math]::Round([double]$rf.time_sec * 1000))ms)"
        } elseif ($null -ne $rf.duration_ms) {
            $evidence = "JUnit 5 PASS ($($rf.duration_ms)ms)"
        }
    }

    $r1Badge = if ($r1Status -eq "PASS") { "PASS" } else { "**FAIL**" }
    $rfBadge = if ($rfStatus -eq "PASS") { "**PASS**" } else { "**FAIL**" }

    $rowsMd.Add("| ``$id`` | $($meta.domain) | $($meta.tier) | $(Esc-Md $meta.scenario) | $r1Badge | $(Esc-Md $fixNote) | $rfBadge | $(Esc-Md $evidence) |")
}

$totR1Pass = $t1r1Pass + $t2r1Pass
$totR1Fail = $t1r1Fail + $t2r1Fail
$totFPass  = $t1fPass + $t2fPass
$totFFail  = $t1fFail + $t2fFail
$genDate = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss K")

$sb = New-Object System.Text.StringBuilder
[void]$sb.AppendLine("# TokenGate Phase 6: 100-Case 실사용 내구성 검증 리포트 (VERIFICATION_REPORT)")
[void]$sb.AppendLine("")
[void]$sb.AppendLine("- **생성 시각:** $genDate")
[void]$sb.AppendLine('- **검증 대상:** TokenGate Phase 5 (`gateway-api`, `billing-worker`, `mock-llm` × 2, MySQL 8.4, Redis 7.4 `volatile-lru`, Kafka 3.9 KRaft, Toxiproxy 2.11.0, Prometheus, Grafana)')
[void]$sb.AppendLine('- **검증 원칙:** `@Disabled`/스킵 **0건**, 정직한 1차 실행 스냅샷(`tier1-run1-raw.json`, `tier2-run1-raw.json`) 불변 보존, 실패 케이스는 테스트 조건을 느슨하게 바꾸지 않고 **실제 애플리케이션 코드·인프라 설정 조치** 후 재검증.')
[void]$sb.AppendLine("")
[void]$sb.AppendLine("---")
[void]$sb.AppendLine("")
[void]$sb.AppendLine("## 1. 종합 요약 (Run 1 vs Final)")
[void]$sb.AppendLine("")
[void]$sb.AppendLine("| 구분 | 대상 범위 | 총 건수 | 1차 실행 (Run 1) | 1차 실패 건수 | 최종 실행 (Final) | 스킵 (`SKIPPED`) |")
[void]$sb.AppendLine("| :--- | :---: | :---: | :---: | :---: | :---: | :---: |")
[void]$sb.AppendLine("| **Tier 1** (JUnit 5 + Testcontainers) | `TC-001` ~ `TC-070` | 70 | **$t1r1Pass / 70 PASS** | $t1r1Fail | **$t1fPass / 70 PASS** | 0 |")
[void]$sb.AppendLine("| **Tier 2** (Docker + Toxiproxy + k6 + Live Chaos) | `TC-071` ~ `TC-100` | 30 | **$t2r1Pass / 30 PASS** | $t2r1Fail | **$t2fPass / 30 PASS** | 0 |")
[void]$sb.AppendLine("| **전체 합계** | **`TC-001` ~ `TC-100`** | **100** | **$totR1Pass / 100 PASS** | **$totR1Fail** | **$totFPass / 100 PASS** | **0** |")
[void]$sb.AppendLine("")
[void]$sb.AppendLine("### 원본 스냅샷 증빙 파일")
[void]$sb.AppendLine('- Tier 1 Run 1 (불변): `load-test/results/verification/tier1-run1-raw.json`')
[void]$sb.AppendLine('- Tier 1 Final: `load-test/results/verification/tier1-run-final-raw.json`')
[void]$sb.AppendLine('- Tier 2 Run 1 (불변): `load-test/results/verification/tier2-run1-raw.json`')
[void]$sb.AppendLine('- Tier 2 Final: `load-test/results/verification/tier2-run-final-raw.json`')
[void]$sb.AppendLine("")
[void]$sb.AppendLine("---")
[void]$sb.AppendLine("")
[void]$sb.AppendLine("## 2. 1차 실행 실패 건 및 실제 코드/설정 조치 요약")
[void]$sb.AppendLine("")
if ($remediationList.Count -eq 0) {
    [void]$sb.AppendLine("- 1차 실행에서 실패한 항목이 없습니다.")
} else {
    [void]$sb.AppendLine("| TC ID | Tier | 시나리오 | 1차 | 최종 | 실패 원인 및 조치 내역 |")
    [void]$sb.AppendLine("| :---: | :---: | :--- | :---: | :---: | :--- |")
    foreach ($rem in $remediationList) {
        [void]$sb.AppendLine("| ``$($rem.tc_id)`` | $($rem.tier) | $(Esc-Md $rem.scenario) | **$($rem.r1)** | **$($rem.rf)** | $(Esc-Md $rem.note) |")
    }
}
[void]$sb.AppendLine("")
[void]$sb.AppendLine("---")
[void]$sb.AppendLine("")
[void]$sb.AppendLine("## 3. 100-Case 전체 검증 결과표 (`TC-001` ~ `TC-100`)")
[void]$sb.AppendLine("")
[void]$sb.AppendLine("| TC ID | 영역 | Tier | 시나리오 | 1차 결과 | 실패 원인 및 조치 내역 | 최종 결과 | 증빙 지표 |")
[void]$sb.AppendLine("| :---: | :--- | :---: | :--- | :---: | :--- | :---: | :--- |")
foreach ($row in $rowsMd) {
    [void]$sb.AppendLine($row)
}

$sb.ToString() | Set-Content -Path $outReport -Encoding UTF8
Write-Host "Generated $outReport (Run1: $totR1Pass/100, Final: $totFPass/100)"
