<#
.SYNOPSIS
    T4-4: Head-to-head SSE concurrency benchmark comparing thread-platform (200 Tomcat + 200 Relay)
    vs thread-virtual (Java 25 Virtual Threads) with JFR profiling (including jdk.VirtualThreadPinned check).
#>
param(
    [string]$Mode = "thread-virtual",
    [int]$TargetVus = 1000,
    [string]$HoldDuration = "60s",
    [int]$HeapMb = 512,
    [string]$RunLabel = ""
)

$ErrorActionPreference = "Stop"

$jdkBin = "C:\Users\user\.gradle\jdks\eclipse_adoptium-25-amd64-windows.2\bin"
$javaExe = Join-Path $jdkBin "java.exe"
$jfrExe = Join-Path $jdkBin "jfr.exe"
$jcmdExe = Join-Path $jdkBin "jcmd.exe"
$root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$resultsDir = Join-Path $root "load-test\results"
New-Item -ItemType Directory -Force -Path $resultsDir | Out-Null

$label = if ($RunLabel) { $RunLabel } else { "phase4-$Mode-${TargetVus}vu-${HeapMb}m" }
$jfrPath = Join-Path $resultsDir "$label.jfr"
$gwJar = Join-Path $root "gateway-api\build\libs\gateway-api-0.1.0-SNAPSHOT.jar"

function Wait-Health([string]$url, [int]$timeoutSec = 60) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $timeoutSec) {
        try {
            $r = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 2
            if ($r.StatusCode -eq 200) { return }
        } catch {}
        Start-Sleep -Milliseconds 500
    }
    throw "Health check timed out for $url"
}

function Sample-SseMetrics {
    $m = (Invoke-WebRequest -Uri "http://localhost:8080/actuator/prometheus" -UseBasicParsing -TimeoutSec 5).Content
    $activeSse = 0; $liveThreads = 0; $heapUsed = 0.0; $heapMax = 0.0; $gcMax = 0.0; $gcCount = 0; $gcSum = 0.0
    foreach ($line in ($m -split "`n")) {
        if ($line -match '^tokengate_sse_active_connections\{.*\}\s+([0-9.eE+-]+)') { $activeSse = [int][double]$Matches[1] }
        elseif ($line -match '^jvm_threads_live_threads\{.*\}\s+([0-9.eE+-]+)') { $liveThreads = [int][double]$Matches[1] }
        elseif ($line -match '^jvm_memory_used_bytes\{.*area="heap".*\}\s+([0-9.eE+-]+)') { $heapUsed += [double]$Matches[1] }
        elseif ($line -match '^jvm_memory_max_bytes\{.*area="heap".*\}\s+([0-9.eE+-]+)') {
            $v = [double]$Matches[1]; if ($v -gt 0) { $heapMax += $v }
        }
        elseif ($line -match '^jvm_gc_pause_seconds_max\{.*\}\s+([0-9.eE+-]+)') {
            $v = [double]$Matches[1]; if ($v -gt $gcMax) { $gcMax = $v }
        }
        elseif ($line -match '^jvm_gc_pause_seconds_count\{.*\}\s+([0-9.eE+-]+)') { $gcCount += [int][double]$Matches[1] }
        elseif ($line -match '^jvm_gc_pause_seconds_sum\{.*\}\s+([0-9.eE+-]+)') { $gcSum += [double]$Matches[1] }
    }
    return [PSCustomObject]@{
        active_sse = $activeSse
        live_threads = $liveThreads
        heap_used_mb = [math]::Round($heapUsed / 1MB, 2)
        heap_max_mb = [math]::Round($heapMax / 1MB, 2)
        gc_max_ms = [math]::Round($gcMax * 1000, 2)
        gc_count = $gcCount
        gc_sum_ms = [math]::Round($gcSum * 1000, 2)
    }
}

Write-Host "=== Starting gateway-api ($label, profile=phase4,$Mode, -Xmx${HeapMb}m, JFR enabled) ==="
Remove-Item $jfrPath -ErrorAction SilentlyContinue
$gwProc = Start-Process -FilePath $javaExe -ArgumentList @(
    "-Xms${HeapMb}m", "-Xmx${HeapMb}m",
    "-XX:+UseG1GC", "-XX:MaxGCPauseMillis=100",
    "-XX:StartFlightRecording=filename=$jfrPath,settings=profile,dumponexit=true",
    "-jar", $gwJar,
    "--spring.profiles.active=phase4,$Mode"
) -NoNewWindow -PassThru -RedirectStandardOutput (Join-Path $resultsDir "$label-gw.log") -RedirectStandardError (Join-Path $resultsDir "$label-gw-err.log")

try {
    Wait-Health "http://localhost:8080/actuator/health"
    $loadTestHostDir = Join-Path $root "load-test"
    $k6Proc = Start-Process -FilePath "docker" -ArgumentList @(
        "run", "--rm",
        "--add-host=host.docker.internal:host-gateway",
        "-e", "BASE_URL=http://host.docker.internal:8080",
        "-e", "TARGET_VUS=$TargetVus",
        "-e", "HOLD_DURATION=$HoldDuration",
        "-e", "MAX_TOKENS=100",
        "-e", "TOKEN_INTERVAL_MS=100",
        "-v", "${loadTestHostDir}:/scripts",
        "grafana/k6:latest", "run",
        "--summary-export=/scripts/results/$label-summary.json",
        "/scripts/scripts/04-sse-concurrency.js"
    ) -NoNewWindow -PassThru -RedirectStandardOutput (Join-Path $resultsDir "$label-k6.log") -RedirectStandardError (Join-Path $resultsDir "$label-k6-err.log")

    $maxSse = 0; $maxThreads = 0; $maxHeap = 0.0; $heapMax = 0.0; $maxGcMs = 0.0
    while (!$k6Proc.HasExited) {
        Start-Sleep -Seconds 3
        try {
            $s = Sample-SseMetrics
            if ($s.active_sse -gt $maxSse) { $maxSse = $s.active_sse }
            if ($s.live_threads -gt $maxThreads) { $maxThreads = $s.live_threads }
            if ($s.heap_used_mb -gt $maxHeap) { $maxHeap = $s.heap_used_mb }
            if ($s.heap_max_mb -gt $heapMax) { $heapMax = $s.heap_max_mb }
            if ($s.gc_max_ms -gt $maxGcMs) { $maxGcMs = $s.gc_max_ms }
        } catch {}
    }

    Start-Sleep -Seconds 5
    $post = Sample-SseMetrics

    # Explicitly dump JFR via jcmd before stopping JVM (guarantees non-empty recording on Windows)
    try {
        & $jcmdExe $gwProc.Id JFR.dump "name=1" "filename=$jfrPath" | Out-Null
    } catch {}

    # Stop gateway-api cleanly
    try {
        $gwProc.CloseMainWindow() | Out-Null
        if (!$gwProc.WaitForExit(5000)) {
            taskkill /PID $gwProc.Id /T /F | Out-Null
        }
    } catch {
        try { $gwProc.Kill() } catch {}
    }
    $gwProc.WaitForExit()
    Start-Sleep -Seconds 1

    # Inspect JFR for jdk.VirtualThreadPinned events
    $pinnedCount = -1
    if (Test-Path $jfrPath) {
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        $jfrOut = & $jfrExe summary $jfrPath 2>$null
        $ErrorActionPreference = $prev
        $pinnedCount = 0
        foreach ($line in $jfrOut) {
            if ($line -match 'jdk\.VirtualThreadPinned\s+(\d+)') {
                $pinnedCount = [int]$Matches[1]
            }
        }
    }

    $k6Json = Get-Content (Join-Path $resultsDir "$label-summary.json") -Raw | ConvertFrom-Json
    $km = $k6Json.metrics
    $obs = [PSCustomObject]@{
        label = $label
        mode = $Mode
        target_vus = $TargetVus
        heap_limit_mb = $HeapMb
        total_streams = $km.http_reqs.count
        sse_done_ok = if ($km.tokengate_sse_done_ok) { $km.tokengate_sse_done_ok.count } else { 0 }
        sse_failed = if ($km.tokengate_sse_failed) { $km.tokengate_sse_failed.count } else { 0 }
        error_rate_pct = [math]::Round($km.http_req_failed.value * 100, 2)
        ttft_p50_ms = if ($km.tokengate_sse_ttft_ms) { [math]::Round($km.tokengate_sse_ttft_ms.med, 2) } else { 0 }
        ttft_p95_ms = if ($km.tokengate_sse_ttft_ms) { [math]::Round($km.tokengate_sse_ttft_ms.'p(95)', 2) } else { 0 }
        ttft_p99_ms = if ($km.tokengate_sse_ttft_ms) { [math]::Round($km.tokengate_sse_ttft_ms.'p(99)', 2) } else { 0 }
        stream_p95_ms = [math]::Round($km.http_req_duration.'p(95)', 2)
        active_sse_max = $maxSse
        active_sse_post = $post.active_sse
        live_platform_threads_max = $maxThreads
        heap_used_max_mb = $maxHeap
        heap_used_post_mb = $post.heap_used_mb
        gc_pause_max_ms = $maxGcMs
        gc_pause_total_count = $post.gc_count
        gc_pause_total_ms = $post.gc_sum_ms
        jfr_virtual_thread_pinned_events = $pinnedCount
    }

    $obs | ConvertTo-Json -Depth 4 | Set-Content (Join-Path $resultsDir "$label-obs.json")
    Write-Host ($obs | ConvertTo-Json -Compress)
} finally {
    if ($gwProc -and !$gwProc.HasExited) {
        try { $gwProc.Kill() } catch {}
    }
}
