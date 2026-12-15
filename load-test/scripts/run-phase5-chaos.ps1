<#
.SYNOPSIS
    T5-2: Executes all 3 live Chaos Engineering tests (C-1 Upstream 503 Storm, C-2a Kafka Outage,
    C-2b Redis Outage, C-3 SSE Mass Client Abort) and records machine-verified Acceptance Criteria results.
#>
$ErrorActionPreference = "Stop"

$javaExe = "C:\Users\user\.gradle\jdks\eclipse_adoptium-25-amd64-windows.2\bin\java.exe"
$root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$resultsDir = Join-Path $root "load-test\results"
$loadTestDir = Join-Path $root "load-test"
$mockJar = Join-Path $root "mock-llm\build\libs\mock-llm-0.1.0-SNAPSHOT.jar"
$gwJar = Join-Path $root "gateway-api\build\libs\gateway-api-0.1.0-SNAPSHOT.jar"
$bwJar = Join-Path $root "billing-worker\build\libs\billing-worker-0.1.0-SNAPSHOT.jar"
$reconcileScript = Join-Path $root "scripts\reconcile-balances.ps1"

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

function Get-PromMetric([string]$pattern) {
    try {
        $m = (Invoke-WebRequest -Uri "http://localhost:8080/actuator/prometheus" -UseBasicParsing -TimeoutSec 3).Content
        foreach ($line in ($m -split "`n")) {
            if ($line -match $pattern) { return [double]$Matches[1] }
        }
    } catch {}
    return -1.0
}

function Get-HeapMb {
    try {
        $m = (Invoke-WebRequest -Uri "http://localhost:8080/actuator/prometheus" -UseBasicParsing -TimeoutSec 3).Content
        $sum = 0.0
        foreach ($line in ($m -split "`n")) {
            if ($line -match '^jvm_memory_used_bytes\{.*area="heap".*\}\s+([0-9.eE+-]+)') { $sum += [double]$Matches[1] }
        }
        return [math]::Round($sum / 1MB, 2)
    } catch { return -1.0 }
}

function Wait-KafkaLagZero([int]$timeoutSec = 90) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $timeoutSec) {
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        $raw = docker exec tokengate-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group tokengate-billing-worker 2>$null
        $ErrorActionPreference = $prev
        $lag = 0L; $seen = $false
        foreach ($line in $raw) {
            if ($line -match 'llm\.usage\.events\s+\d+\s+\d+\s+\d+\s+(\d+)') {
                $seen = $true; $lag += [long]$Matches[1]
            }
        }
        if ($seen -and $lag -eq 0L) {
            Start-Sleep -Seconds 1
            return [math]::Round($sw.Elapsed.TotalSeconds, 2)
        }
        Start-Sleep -Milliseconds 500
    }
    return -1.0
}

function Stop-Proc($p) {
    if ($p -and !$p.HasExited) {
        try { taskkill /PID $p.Id /T /F | Out-Null } catch {}
    }
}

Write-Host "=== Resetting MySQL & Redis ==="
docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -e "TRUNCATE TABLE usage_logs; TRUNCATE TABLE failed_events; UPDATE api_keys SET credit_balance_micros = 10000000000 WHERE key_prefix LIKE 'tg_bench_hot_%'; UPDATE api_keys SET credit_balance_micros = 1000000000 WHERE key_prefix LIKE 'tg_bench_user_%'; UPDATE api_keys SET credit_balance_micros = 1000000000 WHERE key_prefix = 'tg_bench_low_quota'; UPDATE api_keys SET credit_balance_micros = 0 WHERE key_prefix = 'tg_bench_zero_credit';"
docker exec tokengate-redis redis-cli FLUSHDB | Out-Null

$mock1 = $null; $mock2 = $null; $gw = $null; $bw = $null
try {
    $mock1 = Start-Process -FilePath $javaExe -ArgumentList "-Xms256m","-Xmx256m","-jar",$mockJar,"--server.port=8090" -NoNewWindow -PassThru
    $mock2 = Start-Process -FilePath $javaExe -ArgumentList "-Xms256m","-Xmx256m","-jar",$mockJar,"--server.port=8091" -NoNewWindow -PassThru
    $bw    = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
    $gw    = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-XX:+UseG1GC","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual" -NoNewWindow -PassThru

    Wait-Health "http://localhost:8090/actuator/health"
    Wait-Health "http://localhost:8091/actuator/health"
    Wait-Health "http://localhost:8081/actuator/health"
    Wait-Health "http://localhost:8080/actuator/health"

    # ================= CHAOS 1: Upstream 503 Storm -> Circuit Breaker + Backup Fallback =================
    Write-Host "=== CHAOS 1: Upstream 503 Storm (60s) ==="
    $c1Proc = Start-Process -FilePath "docker" -ArgumentList @(
        "run","--rm","--add-host=host.docker.internal:host-gateway",
        "-e","BASE_URL=http://host.docker.internal:8080","-e","DURATION=95s",
        "-v","${loadTestDir}:/scripts","grafana/k6:latest","run",
        "--summary-export=/scripts/results/chaos1-summary.json",
        "/scripts/scripts/chaos-1-upstream-storm.js"
    ) -NoNewWindow -PassThru

    Start-Sleep -Seconds 10
    $injectStart = [System.Diagnostics.Stopwatch]::StartNew()
    Invoke-WebRequest -Uri "http://localhost:8090/mock/admin/faults" -Method Post -ContentType "application/json" -Body '{"override_enabled":true,"fail_rate":0.8,"fail_status":503,"delay_ms":20}' -UseBasicParsing | Out-Null

    $timeToOpen = -1.0
    while ($injectStart.Elapsed.TotalSeconds -lt 60) {
        $cbState = Get-PromMetric '^tokengate_circuitbreaker_state\{.*\}\s+([0-9.eE+-]+)'
        if ($cbState -eq 1.0 -and $timeToOpen -lt 0) {
            $timeToOpen = [math]::Round($injectStart.Elapsed.TotalSeconds, 2)
            Write-Host "C-1 CircuitBreaker OPENED in ${timeToOpen}s"
        }
        Start-Sleep -Milliseconds 500
    }

    # Clear fault and measure auto-recovery to CLOSED (0.0)
    $recoverStart = [System.Diagnostics.Stopwatch]::StartNew()
    Invoke-WebRequest -Uri "http://localhost:8090/mock/admin/faults" -Method Post -ContentType "application/json" -Body '{"override_enabled":false,"fail_rate":0.0,"fail_status":503}' -UseBasicParsing | Out-Null

    $timeToClose = -1.0
    while (!$c1Proc.HasExited) {
        $cbState = Get-PromMetric '^tokengate_circuitbreaker_state\{.*\}\s+([0-9.eE+-]+)'
        if ($cbState -eq 0.0 -and $timeToClose -lt 0) {
            $timeToClose = [math]::Round($recoverStart.Elapsed.TotalSeconds, 2)
            Write-Host "C-1 CircuitBreaker RECOVERED to CLOSED in ${timeToClose}s"
        }
        Start-Sleep -Milliseconds 500
    }

    $c1m = (Get-Content (Join-Path $resultsDir "chaos1-summary.json") -Raw | ConvertFrom-Json).metrics
    $c1Obs = [PSCustomObject]@{
        chaos = "C-1-upstream-storm"
        total_reqs = $c1m.http_reqs.count
        http_200 = $c1m.tokengate_http_200.count
        http_5xx = if ($c1m.tokengate_http_5xx) { $c1m.tokengate_http_5xx.count } else { 0 }
        error_rate_pct = [math]::Round($c1m.http_req_failed.value * 100, 2)
        node_primary = if ($c1m.tokengate_node_primary) { $c1m.tokengate_node_primary.count } else { 0 }
        node_backup = if ($c1m.tokengate_node_backup) { $c1m.tokengate_node_backup.count } else { 0 }
        cb_time_to_open_sec = $timeToOpen
        cb_time_to_close_sec = $timeToClose
        fallback_metric_total = Get-PromMetric '^tokengate_circuitbreaker_fallback_total\{.*\}\s+([0-9.eE+-]+)'
    }
    $c1Obs | ConvertTo-Json | Set-Content (Join-Path $resultsDir "chaos1-obs.json")
    Write-Host ($c1Obs | ConvertTo-Json -Compress)

    # ================= CHAOS 2a: Kafka Outage (30s) -> Redis Fallback List Zero-Loss =================
    Write-Host "=== CHAOS 2a: Kafka Outage (30s) ==="
    Wait-KafkaLagZero | Out-Null
    $logsBeforeC2a = [long](docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -N -e "SELECT COUNT(*) FROM usage_logs;" 2>$null).Trim()

    $c2aProc = Start-Process -FilePath "docker" -ArgumentList @(
        "run","--rm","--add-host=host.docker.internal:host-gateway",
        "-e","BASE_URL=http://host.docker.internal:8080","-e","DURATION=50s",
        "-v","${loadTestDir}:/scripts","grafana/k6:latest","run",
        "--summary-export=/scripts/results/chaos2a-summary.json",
        "/scripts/scripts/chaos-2-steady-load.js"
    ) -NoNewWindow -PassThru

    Start-Sleep -Seconds 8
    Write-Host "Stopping tokengate-kafka..."
    docker stop tokengate-kafka | Out-Null
    Start-Sleep -Seconds 25
    Write-Host "Restarting tokengate-kafka..."
    docker start tokengate-kafka | Out-Null
    $c2aProc.WaitForExit()

    # Wait up to 90s for Redis Fallback List to drain to 0 and Kafka Lag to 0
    $drainSw = [System.Diagnostics.Stopwatch]::StartNew()
    while ($drainSw.Elapsed.TotalSeconds -lt 90) {
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        $fbLen = [long](docker exec tokengate-redis redis-cli LLEN tg:fallback:usage_events 2>$null).Trim()
        $ErrorActionPreference = $prev
        if ($fbLen -eq 0) { break }
        Start-Sleep -Seconds 2
    }
    $fbDrainSec = [math]::Round($drainSw.Elapsed.TotalSeconds, 2)
    Start-Sleep -Seconds 5
    Wait-KafkaLagZero | Out-Null
    $logsAfterC2a = [long](docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -N -e "SELECT COUNT(*) FROM usage_logs;" 2>$null).Trim()

    $c2am = (Get-Content (Join-Path $resultsDir "chaos2a-summary.json") -Raw | ConvertFrom-Json).metrics
    $c2a200 = $c2am.tokengate_http_200.count
    $c2aDbDelta = $logsAfterC2a - $logsBeforeC2a
    $c2aObs = [PSCustomObject]@{
        chaos = "C-2a-kafka-outage"
        total_reqs = $c2am.http_reqs.count
        http_200 = $c2a200
        http_200_rate_pct = [math]::Round(($c2a200 / $c2am.http_reqs.count) * 100, 2)
        db_usage_logs_delta = $c2aDbDelta
        events_lost = ($c2a200 - $c2aDbDelta)
        fallback_pushed_total = Get-PromMetric '^tokengate_kafka_fallback_pushed_total\{.*\}\s+([0-9.eE+-]+)'
        fallback_drained_total = Get-PromMetric '^tokengate_kafka_fallback_drained_total\{.*\}\s+([0-9.eE+-]+)'
        fallback_drain_sec = $fbDrainSec
    }
    $c2aObs | ConvertTo-Json | Set-Content (Join-Path $resultsDir "chaos2a-obs.json")
    Write-Host ($c2aObs | ConvertTo-Json -Compress)

    # ================= CHAOS 2b: Redis Outage (20s) -> Fail-Closed 503 & Auto-Recovery =================
    Write-Host "=== CHAOS 2b: Redis Outage (20s, Fail-Closed) ==="
    $c2bProc = Start-Process -FilePath "docker" -ArgumentList @(
        "run","--rm","--add-host=host.docker.internal:host-gateway",
        "-e","BASE_URL=http://host.docker.internal:8080","-e","DURATION=45s",
        "-v","${loadTestDir}:/scripts","grafana/k6:latest","run",
        "--summary-export=/scripts/results/chaos2b-summary.json",
        "/scripts/scripts/chaos-2-steady-load.js"
    ) -NoNewWindow -PassThru

    Start-Sleep -Seconds 8
    Write-Host "Stopping tokengate-redis..."
    docker stop tokengate-redis | Out-Null
    Start-Sleep -Seconds 20
    Write-Host "Restarting tokengate-redis..."
    docker start tokengate-redis | Out-Null
    $c2bProc.WaitForExit()
    Start-Sleep -Seconds 3

    # Verify auto-recovery with a live 200 OK request
    $recResp = Invoke-WebRequest -Uri "http://localhost:8080/v1/chat/completions" -Method Post -ContentType "application/json" -Headers @{ Authorization = "Bearer tg_bench_user_0001" } -Body '{"model":"gpt-4o-mini-mock","messages":[{"role":"user","content":"recovery check"}],"max_tokens":16,"stream":false,"mock_options":{"delay_ms":5}}' -UseBasicParsing
    $c2bm = (Get-Content (Join-Path $resultsDir "chaos2b-summary.json") -Raw | ConvertFrom-Json).metrics
    $c2bObs = [PSCustomObject]@{
        chaos = "C-2b-redis-outage"
        total_reqs = $c2bm.http_reqs.count
        http_200 = if ($c2bm.tokengate_http_200) { $c2bm.tokengate_http_200.count } else { 0 }
        http_503_fail_closed = if ($c2bm.tokengate_http_503) { $c2bm.tokengate_http_503.count } else { 0 }
        http_500_unhandled = if ($c2bm.tokengate_http_500) { $c2bm.tokengate_http_500.count } else { 0 }
        latency_p99_ms = [math]::Round($c2bm.http_req_duration.'p(99)', 2)
        post_restart_status = $recResp.StatusCode
    }
    $c2bObs | ConvertTo-Json | Set-Content (Join-Path $resultsDir "chaos2b-obs.json")
    Write-Host ($c2bObs | ConvertTo-Json -Compress)

    # ================= CHAOS 3: SSE Mass Client Abort (1,000 SSE, 500 Aborted at 2s) =================
    Write-Host "=== CHAOS 3: SSE Mass Client Abort (1,000 SSE -> 500 aborted at 2s) ==="
    Wait-KafkaLagZero | Out-Null
    # Clean slate for exact 1,002-account refund reconciliation on Chaos 3
    docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -e "TRUNCATE TABLE usage_logs; UPDATE api_keys SET credit_balance_micros = 10000000000 WHERE key_prefix LIKE 'tg_bench_hot_%'; UPDATE api_keys SET credit_balance_micros = 1000000000 WHERE key_prefix LIKE 'tg_bench_user_%'; UPDATE api_keys SET credit_balance_micros = 1000000000 WHERE key_prefix = 'tg_bench_low_quota'; UPDATE api_keys SET credit_balance_micros = 0 WHERE key_prefix = 'tg_bench_zero_credit';"
    docker exec tokengate-redis redis-cli FLUSHDB | Out-Null

    $heapBeforeC3 = Get-HeapMb
    $c3Proc = Start-Process -FilePath "docker" -ArgumentList @(
        "run","--rm","--add-host=host.docker.internal:host-gateway",
        "-e","BASE_URL=http://host.docker.internal:8080",
        "-v","${loadTestDir}:/scripts","grafana/k6:latest","run",
        "--summary-export=/scripts/results/chaos3-summary.json",
        "/scripts/scripts/chaos-3-sse-mass-abort.js"
    ) -NoNewWindow -PassThru

    $peakActive = 0; $activeAt7s = -1
    $c3Sw = [System.Diagnostics.Stopwatch]::StartNew()
    while (!$c3Proc.HasExited) {
        Start-Sleep -Seconds 1
        $act = [int](Get-PromMetric '^tokengate_sse_active_connections\{.*\}\s+([0-9.eE+-]+)')
        if ($act -gt $peakActive) { $peakActive = $act }
        if ($c3Sw.Elapsed.TotalSeconds -ge 6.5 -and $activeAt7s -lt 0) {
            $activeAt7s = $act
        }
    }
    Start-Sleep -Seconds 4
    $activeAfter = [int](Get-PromMetric '^tokengate_sse_active_connections\{.*\}\s+([0-9.eE+-]+)')
    $heapAfterC3 = Get-HeapMb
    Wait-KafkaLagZero | Out-Null

    $statusRows = docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -N -e "SELECT status, COUNT(*) FROM usage_logs GROUP BY status;" 2>$null
    $cancelledDb = 0; $completedDb = 0
    foreach ($r in $statusRows) {
        if ($r -match '^CANCELLED\t(\d+)') { $cancelledDb = [int]$Matches[1] }
        elseif ($r -match '^COMPLETED\t(\d+)') { $completedDb = [int]$Matches[1] }
    }

    & $reconcileScript -Label "chaos3-reconcile"

    $c3Obs = [PSCustomObject]@{
        chaos = "C-3-sse-mass-abort"
        peak_active_sse = $peakActive
        active_sse_after_abort_5s = $activeAt7s
        active_sse_post_test = $activeAfter
        db_cancelled_count = $cancelledDb
        db_completed_count = $completedDb
        heap_before_mb = $heapBeforeC3
        heap_after_mb = $heapAfterC3
    }
    $c3Obs | ConvertTo-Json | Set-Content (Join-Path $resultsDir "chaos3-obs.json")
    Write-Host ($c3Obs | ConvertTo-Json -Compress)
    Write-Host "=== ALL 3 CHAOS SCENARIOS COMPLETED ==="
} finally {
    Stop-Proc $gw
    Stop-Proc $bw
    Stop-Proc $mock1
    Stop-Proc $mock2
}
