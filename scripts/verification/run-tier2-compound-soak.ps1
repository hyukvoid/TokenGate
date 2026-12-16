<#
.SYNOPSIS
    Tier 2 Suite C: Extended Soak, -Xmx256m Pressure, Compound Faults, Replay, DR & Final Audit (TC-091 ~ TC-100).
#>
param(
    [string]$OutputJsonPath = "c:\TokenGate\load-test\results\verification\tier2-suiteC.json",
    [string]$SoakDuration = "600s"
)

$ErrorActionPreference = "Stop"

$javaExe = "C:\Users\user\.gradle\jdks\eclipse_adoptium-25-amd64-windows.2\bin\java.exe"
$root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$mockJar = Join-Path $root "mock-llm\build\libs\mock-llm-0.1.0-SNAPSHOT.jar"
$gwJar = Join-Path $root "gateway-api\build\libs\gateway-api-0.1.0-SNAPSHOT.jar"
$bwJar = Join-Path $root "billing-worker\build\libs\billing-worker-0.1.0-SNAPSHOT.jar"
$reconcileScript = Join-Path $root "scripts\reconcile-balances.ps1"
$replayNdjsonScript = Join-Path $root "scripts\replay-ndjson-fallback.ps1"
$replayDlqScript = Join-Path $root "scripts\replay-dlq-events.ps1"
$logsDir = Join-Path $root "logs"
New-Item -ItemType Directory -Force -Path $logsDir | Out-Null

$results = New-Object System.Collections.Generic.List[object]

function Record-TC([string]$id, [string]$status, [string]$evidence, [string]$failure = "") {
    $obj = [PSCustomObject]@{
        tc_id = $id
        status = $status
        evidence = $evidence
        failure_message = $failure
    }
    $results.Add($obj)
    Write-Host ("[{0}] {1} | {2} {3}" -f $status, $id, $evidence, $failure)
}

function Exec-Sql([string]$sql) {
    $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    $out = docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -N -e $sql 2>$null
    $ErrorActionPreference = $prev
    return $out
}

function Reset-CleanState {
    Exec-Sql "TRUNCATE TABLE usage_logs; TRUNCATE TABLE failed_events; UPDATE api_keys SET credit_balance_micros = 10000000000 WHERE key_prefix LIKE 'tg_bench_hot_%'; UPDATE api_keys SET credit_balance_micros = 1000000000 WHERE key_prefix LIKE 'tg_bench_user_%'; UPDATE api_keys SET credit_balance_micros = 1000000000 WHERE key_prefix = 'tg_bench_low_quota'; UPDATE api_keys SET credit_balance_micros = 0 WHERE key_prefix = 'tg_bench_zero_credit';" | Out-Null
    $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    docker exec tokengate-redis redis-cli FLUSHDB 2>$null | Out-Null
    $ErrorActionPreference = $prev
}

function Wait-Health([string]$url, [int]$timeoutSec = 60) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $timeoutSec) {
        try {
            $r = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 2
            if ($r.StatusCode -eq 200) { return }
        } catch {}
        Start-Sleep -Milliseconds 500
    }
    throw "Health timeout for $url"
}

function Wait-KafkaReady([int]$timeoutSec = 60) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $timeoutSec) {
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        docker exec tokengate-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>$null | Out-Null
        $ok = ($LASTEXITCODE -eq 0)
        $ErrorActionPreference = $prev
        if ($ok) { Start-Sleep -Seconds 2; return }
        Start-Sleep -Seconds 1
    }
    throw "Kafka did not become ready within ${timeoutSec}s"
}

function Wait-RedisReady([int]$timeoutSec = 30) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $timeoutSec) {
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        $pong = docker exec tokengate-redis redis-cli PING 2>$null
        $ErrorActionPreference = $prev
        if ($pong -match "PONG") { return }
        Start-Sleep -Milliseconds 500
    }
    throw "Redis did not become ready within ${timeoutSec}s"
}

function Wait-KafkaLagZero([int]$timeoutSec = 120) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $timeoutSec) {
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        $raw = docker exec tokengate-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group tokengate-billing-worker 2>$null
        $ErrorActionPreference = $prev
        $lag = 0L; $seen = $false
        foreach ($line in $raw) {
            if ($line -match 'llm\.usage\.events\s+\d+\s+\d+\s+\d+\s+(\d+)') { $seen = $true; $lag += [long]$Matches[1] }
        }
        if ($seen -and $lag -eq 0L) { Start-Sleep -Seconds 1; return [math]::Round($sw.Elapsed.TotalSeconds, 2) }
        Start-Sleep -Milliseconds 500
    }
    return -1.0
}

function Get-PromContent([int]$port = 8080) {
    try { return (Invoke-WebRequest -Uri "http://localhost:$port/actuator/prometheus" -UseBasicParsing -TimeoutSec 3).Content } catch { return "" }
}

function Get-HeapMb([string]$prom) {
    $sum = 0.0
    foreach ($line in ($prom -split "`n")) {
        if ($line -match '^jvm_memory_used_bytes\{.*area="heap".*\}\s+([0-9.eE+-]+)') { $sum += [double]$Matches[1] }
    }
    return [math]::Round($sum / 1MB, 2)
}

function Get-PromMetricVal([string]$prom, [string]$pattern) {
    foreach ($line in ($prom -split "`n")) {
        if ($line -match $pattern) { return [double]$Matches[1] }
    }
    return -1.0
}

function Invoke-Reconcile([string]$label) {
    $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    $out = & $reconcileScript -Label $label 2>&1
    $code = $LASTEXITCODE
    $ErrorActionPreference = $prev
    return [PSCustomObject]@{ ok = ($code -eq 0); raw = ($out -join " ") }
}

function Kill-Proc($p) {
    if ($p -and !$p.HasExited) { try { taskkill /PID $p.Id /T /F | Out-Null } catch {} }
}

function Send-Req([string]$key, [string]$prompt, [int]$maxTokens = 16) {
    $body = @{
        model = "gpt-4o-mini-mock"
        messages = @(@{ role = "user"; content = $prompt })
        max_tokens = $maxTokens
        temperature = 0.7
        stream = $false
        mock_options = @{ delay_ms = 5 }
    } | ConvertTo-Json -Depth 4
    try {
        $r = Invoke-WebRequest -Uri "http://localhost:8080/v1/chat/completions" -Method Post -ContentType "application/json" -Headers @{ Authorization = "Bearer $key" } -Body $body -TimeoutSec 15 -UseBasicParsing
        return $r.StatusCode
    } catch [System.Net.WebException] {
        if ($_.Exception.Response) { return [int]$_.Exception.Response.StatusCode } else { return 0 }
    } catch { return 0 }
}

$mock1 = $null; $mock2 = $null; $gw = $null; $bw = $null
try {
    $mock1 = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$mockJar,"--server.port=8090" -NoNewWindow -PassThru
    $mock2 = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$mockJar,"--server.port=8091" -NoNewWindow -PassThru
    Wait-Health "http://localhost:8090/actuator/health"
    Wait-Health "http://localhost:8091/actuator/health"

    # =========================================================================
    # TC-091: Extended Soak Test (10m continuous 200 RPS JSON + 200 concurrent SSE)
    # =========================================================================
    try {
        Reset-CleanState
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-XX:+UseG1GC","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"

        Write-Host "=== TC-091: Starting Soak Test (Duration=$SoakDuration, 200 RPS JSON + 200 SSE) ==="
        $soakJob = Start-Job -ScriptBlock {
            param($r, $dur)
            docker run --rm --add-host=host.docker.internal:host-gateway -v "${r}\load-test:/scripts" -e BASE_URL=http://host.docker.internal:8080 -e DURATION=$dur -e JSON_RPS=200 -e SSE_VUS=200 grafana/k6:latest run --summary-export=/scripts/results/verification/tc091-k6.json /scripts/scripts/tier2-soak-mixed.js 2>&1 | Out-Null
        } -ArgumentList $root, $SoakDuration

        $heapSamples = New-Object System.Collections.Generic.List[double]
        $gcMaxSamples = New-Object System.Collections.Generic.List[double]
        while ($soakJob.State -eq "Running") {
            Start-Sleep -Seconds 20
            $prom = Get-PromContent 8080
            if ($prom) {
                $h = Get-HeapMb $prom
                $gcMax = [math]::Round((Get-PromMetricVal $prom '^jvm_gc_pause_seconds_max\{.*\}\s+([0-9.eE+-]+)') * 1000.0, 2)
                if ($h -gt 0) { $heapSamples.Add($h) }
                if ($gcMax -ge 0) { $gcMaxSamples.Add($gcMax) }
                Write-Host "  [Soak sample] heap=${h}MB gc_max=${gcMax}ms"
            }
        }
        $soakJob | Wait-Job | Out-Null; $soakJob | Remove-Job -Force

        Start-Sleep -Seconds 5
        $promAfter = Get-PromContent 8080
        $activeSse = [int](Get-PromMetricVal $promAfter '^tokengate_sse_active_connections\{.*\}\s+([0-9.eE+-]+)')
        $finalHeap = Get-HeapMb $promAfter
        $peakHeap = if ($heapSamples.Count -gt 0) { ($heapSamples | Measure-Object -Maximum).Maximum } else { $finalHeap }
        $sortedGc = $gcMaxSamples | Sort-Object
        $gcP99 = if ($sortedGc.Count -gt 0) { $sortedGc[[int][math]::Min($sortedGc.Count - 1, [math]::Floor($sortedGc.Count * 0.99))] } else { 0 }

        $sum = Get-Content (Join-Path $root "load-test\results\verification\tc091-k6.json") -Raw | ConvertFrom-Json
        $jOk = if ($sum.metrics.tokengate_soak_json_ok) { [int]$sum.metrics.tokengate_soak_json_ok.count } else { 0 }
        $jFail = if ($sum.metrics.tokengate_soak_json_fail) { [int]$sum.metrics.tokengate_soak_json_fail.count } else { 0 }
        $sOk = if ($sum.metrics.tokengate_soak_sse_ok) { [int]$sum.metrics.tokengate_soak_sse_ok.count } else { 0 }
        $sFail = if ($sum.metrics.tokengate_soak_sse_fail) { [int]$sum.metrics.tokengate_soak_sse_fail.count } else { 0 }
        $totalReqs = $jOk + $jFail + $sOk + $sFail
        $errPct = if ($totalReqs -gt 0) { [math]::Round((($jFail + $sFail) / $totalReqs) * 100.0, 3) } else { 100.0 }

        Wait-KafkaLagZero 120 | Out-Null
        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null

        if ($totalReqs -gt 0 -and $errPct -lt 0.1 -and $activeSse -eq 0 -and $gcP99 -lt 100.0 -and $finalHeap -lt 450.0) {
            Record-TC "TC-091" "PASS" "Soak($SoakDuration): total=$totalReqs (JSON=$jOk, SSE=$sOk), err=${errPct}%, peakHeap=${peakHeap}MB, finalHeap=${finalHeap}MB, gcMaxP99=${gcP99}ms, active_sse=$activeSse"
        } else {
            Record-TC "TC-091" "FAIL" "total=$totalReqs err=${errPct}% peakHeap=${peakHeap}MB finalHeap=${finalHeap}MB gcP99=${gcP99}ms active_sse=$activeSse" "Soak criteria exceeded"
        }
    } catch { Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null; Record-TC "TC-091" "FAIL" "" $_.Exception.Message }

    # =========================================================================
    # TC-092: -Xmx256m Extreme Heap Pressure (1,500 SSE spike -> 100 VU) + 0 JVM Crash + 200 OK Recovery
    # =========================================================================
    try {
        Reset-CleanState
        $tc92Out = Join-Path $logsDir "tc092-gw-out.log"
        $tc92Err = Join-Path $logsDir "tc092-gw-err.log"
        if (Test-Path $tc92Out) { Remove-Item $tc92Out -Force }
        if (Test-Path $tc92Err) { Remove-Item $tc92Err -Force }

        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms256m","-Xmx256m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms128m","-Xmx256m","-XX:+UseG1GC","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual" -RedirectStandardOutput $tc92Out -RedirectStandardError $tc92Err -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"

        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        docker run --rm --add-host=host.docker.internal:host-gateway -v "${root}\load-test:/scripts" -e BASE_URL=http://host.docker.internal:8080 grafana/k6:latest run --summary-export=/scripts/results/verification/tc092-k6.json /scripts/scripts/tier2-xmx256-spike.js 2>&1 | Out-Null
        $ErrorActionPreference = $prev

        Start-Sleep -Seconds 3
        $alive = (-not $gw.HasExited)
        $postOk = 0
        if ($alive) {
            for ($i = 0; $i -lt 10; $i++) {
                if ((Send-Req "tg_bench_user_0092" "post-256m-$i") -eq 200) { $postOk++ }
            }
        }
        $activeSse = if ($alive) { [int](Get-PromMetricVal (Get-PromContent 8080) '^tokengate_sse_active_connections\{.*\}\s+([0-9.eE+-]+)') } else { -1 }
        $sum = Get-Content (Join-Path $root "load-test\results\verification\tc092-k6.json") -Raw | ConvertFrom-Json
        $s200 = if ($sum.metrics.tokengate_xmx256_200) { [int]$sum.metrics.tokengate_xmx256_200.count } else { 0 }
        $s503 = if ($sum.metrics.tokengate_xmx256_503) { [int]$sum.metrics.tokengate_xmx256_503.count } else { 0 }
        $sErr = if ($sum.metrics.tokengate_xmx256_err) { [int]$sum.metrics.tokengate_xmx256_err.count } else { 0 }

        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null
        $combinedLog = (Get-Content $tc92Out -Raw -ErrorAction SilentlyContinue) + "`n" + (Get-Content $tc92Err -Raw -ErrorAction SilentlyContinue)
        $oomHits = ([regex]::Matches($combinedLog, "OutOfMemoryError")).Count

        if ($alive -and $oomHits -eq 0 -and $postOk -eq 10 -and $activeSse -eq 0) {
            Record-TC "TC-092" "PASS" "-Xmx256m 1500 SSE spike: alive=$alive, OOM=$oomHits, spike(200=$s200,503=$s503,err=$sErr), recovery=10/10 200 OK, active_sse=$activeSse"
        } else {
            Record-TC "TC-092" "FAIL" "alive=$alive OOM=$oomHits spike(200=$s200,503=$s503,err=$sErr) postOk=$postOk/10 active_sse=$activeSse" "JVM OOM or failed recovery under -Xmx256m"
        }
    } catch { Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null; Record-TC "TC-092" "FAIL" "" $_.Exception.Message }

    # =========================================================================
    # TC-093: Compound Fault 1 — Primary 503 Storm + Kafka 15s Outage simultaneously
    # =========================================================================
    try {
        Reset-CleanState
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual","--tokengate.cb.wait-open-seconds=5","--tokengate.cb.sliding-window-size=10","--tokengate.cb.min-calls=6" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"

        $k6Job = Start-Job -ScriptBlock {
            param($r)
            docker run --rm --add-host=host.docker.internal:host-gateway -v "${r}\load-test:/scripts" -e BASE_URL=http://host.docker.internal:8080 -e RATE=80 -e DURATION=35s grafana/k6:latest run --summary-export=/scripts/results/verification/tc093-k6.json /scripts/scripts/tier2-rate-load.js 2>&1 | Out-Null
        } -ArgumentList $root

        Start-Sleep -Seconds 5
        Invoke-WebRequest -Uri "http://localhost:8090/mock/admin/faults" -Method Post -ContentType "application/json" -Body '{"override_enabled":true,"fail_rate":1.0,"fail_status":503,"delay_ms":10}' -UseBasicParsing | Out-Null
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        docker stop tokengate-kafka 2>$null | Out-Null
        $ErrorActionPreference = $prev
        Start-Sleep -Seconds 15

        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        $fallbackDepth = [long](docker exec tokengate-redis redis-cli LLEN "tg:fallback:usage_events" 2>$null).Trim()
        docker start tokengate-kafka 2>$null | Out-Null
        $ErrorActionPreference = $prev
        Invoke-WebRequest -Uri "http://localhost:8090/mock/admin/faults" -Method Post -ContentType "application/json" -Body '{"override_enabled":false,"fail_rate":0.0,"fail_status":503}' -UseBasicParsing | Out-Null

        $k6Job | Wait-Job -Timeout 60 | Out-Null; $k6Job | Remove-Job -Force
        Wait-KafkaReady 60
        # Wait for Redis fallback list drain scheduler (runs every 5s)
        $swDrain = [System.Diagnostics.Stopwatch]::StartNew()
        while ($swDrain.Elapsed.TotalSeconds -lt 60) {
            $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
            $rem = [long](docker exec tokengate-redis redis-cli LLEN "tg:fallback:usage_events" 2>$null).Trim()
            $ErrorActionPreference = $prev
            if ($rem -eq 0L) { break }
            Start-Sleep -Seconds 1
        }
        $lagSec = Wait-KafkaLagZero 90

        $sum = Get-Content (Join-Path $root "load-test\results\verification\tc093-k6.json") -Raw | ConvertFrom-Json
        $c200 = if ($sum.metrics.tokengate_http_200) { [int]$sum.metrics.tokengate_http_200.count } else { 0 }
        $c500 = if ($sum.metrics.tokengate_http_500) { [int]$sum.metrics.tokengate_http_500.count } else { 0 }
        $c503 = if ($sum.metrics.tokengate_http_503) { [int]$sum.metrics.tokengate_http_503.count } else { 0 }
        $tot = $c200 + $c500 + $c503
        $pct200 = if ($tot -gt 0) { [math]::Round(($c200 / $tot) * 100.0, 2) } else { 0.0 }
        $dbCnt = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs;").Trim()
        $rec = Invoke-Reconcile "tc093"
        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null

        if ($pct200 -ge 98.0 -and $dbCnt -eq $c200 -and $rec.ok -and $fallbackDepth -gt 0) {
            Record-TC "TC-093" "PASS" "Primary 503 + Kafka down 15s: HTTP 200=$c200/$tot (${pct200}%), Redis fallback buffered=$fallbackDepth->0, DB=$dbCnt (0 lost), reconcile=0 drift"
        } else {
            Record-TC "TC-093" "FAIL" "200=$c200/$tot (${pct200}%) fallbackPeak=$fallbackDepth DB=$dbCnt rec=$($rec.ok)" "Compound fault 1 lost events or failed fallback"
        }
    } catch {
        try { docker start tokengate-kafka 2>$null | Out-Null } catch {}
        try { Invoke-WebRequest -Uri "http://localhost:8090/mock/admin/faults" -Method Post -ContentType "application/json" -Body '{"override_enabled":false,"fail_rate":0.0}' -UseBasicParsing | Out-Null } catch {}
        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null
        Record-TC "TC-093" "FAIL" "" $_.Exception.Message
    }

    # =========================================================================
    # TC-094: Compound Fault 2 — 1,000 SSE (500 aborted at 2s) + billing-worker SIGKILL
    # =========================================================================
    try {
        Reset-CleanState
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"

        $k6Job = Start-Job -ScriptBlock {
            param($r)
            docker run --rm --add-host=host.docker.internal:host-gateway -v "${r}\load-test:/scripts" -e BASE_URL=http://host.docker.internal:8080 grafana/k6:latest run /scripts/scripts/chaos-3-sse-mass-abort.js 2>&1 | Out-Null
        } -ArgumentList $root

        Start-Sleep -Seconds 3
        Kill-Proc $bw; $bw = $null
        Start-Sleep -Seconds 5
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"

        $k6Job | Wait-Job -Timeout 90 | Out-Null; $k6Job | Remove-Job -Force
        Start-Sleep -Seconds 3
        $activeSse = [int](Get-PromMetricVal (Get-PromContent 8080) '^tokengate_sse_active_connections\{.*\}\s+([0-9.eE+-]+)')
        $lagSec = Wait-KafkaLagZero 90

        $cancelled = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs WHERE status = 'CANCELLED';").Trim()
        $completed = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs WHERE status = 'COMPLETED';").Trim()
        $rec = Invoke-Reconcile "tc094"
        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null

        if ($activeSse -eq 0 -and $cancelled -ge 450 -and $completed -ge 450 -and $rec.ok) {
            Record-TC "TC-094" "PASS" "1000 SSE (500 abort) + worker SIGKILL: COMPLETED=$completed, CANCELLED=$cancelled, active_sse=$activeSse, reconcile=0 drift"
        } else {
            Record-TC "TC-094" "FAIL" "active_sse=$activeSse COMPLETED=$completed CANCELLED=$cancelled rec=$($rec.ok)" "Compound fault 2 mismatch or leak"
        }
    } catch { Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null; Record-TC "TC-094" "FAIL" "" $_.Exception.Message }

    # =========================================================================
    # TC-095: Compound Fault 3 — Kafka + Redis simultaneous 12s outage -> Fail-Closed 503 + recovery
    # =========================================================================
    try {
        Reset-CleanState
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"

        $k6Job = Start-Job -ScriptBlock {
            param($r)
            docker run --rm --add-host=host.docker.internal:host-gateway -v "${r}\load-test:/scripts" -e BASE_URL=http://host.docker.internal:8080 -e RATE=60 -e DURATION=30s grafana/k6:latest run --summary-export=/scripts/results/verification/tc095-k6.json /scripts/scripts/tier2-rate-load.js 2>&1 | Out-Null
        } -ArgumentList $root

        Start-Sleep -Seconds 5
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        docker stop tokengate-kafka tokengate-redis 2>$null | Out-Null
        $ErrorActionPreference = $prev
        Start-Sleep -Seconds 12

        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        docker start tokengate-redis tokengate-kafka 2>$null | Out-Null
        $ErrorActionPreference = $prev
        Wait-RedisReady 30
        Wait-KafkaReady 60
        $k6Job | Wait-Job -Timeout 60 | Out-Null; $k6Job | Remove-Job -Force

        Start-Sleep -Seconds 3
        $recOk = 0
        for ($i = 0; $i -lt 10; $i++) {
            if ((Send-Req "tg_bench_user_0095" "after-dual-outage-$i") -eq 200) { $recOk++ }
        }
        $sum = Get-Content (Join-Path $root "load-test\results\verification\tc095-k6.json") -Raw | ConvertFrom-Json
        $c503 = if ($sum.metrics.tokengate_http_503) { [int]$sum.metrics.tokengate_http_503.count } else { 0 }
        $c500 = if ($sum.metrics.tokengate_http_500) { [int]$sum.metrics.tokengate_http_500.count } else { 0 }

        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null

        if ($c503 -gt 0 -and $c500 -eq 0 -and $recOk -eq 10) {
            Record-TC "TC-095" "PASS" "Kafka+Redis dual outage 12s: Fail-Closed 503=$c503, unhandled 500=$c500, post-restart recovery=10/10 200 OK"
        } else {
            Record-TC "TC-095" "FAIL" "503=$c503 500=$c500 recOk=$recOk/10" "Dual outage caused 500s or failed recovery"
        }
    } catch {
        try { docker start tokengate-redis tokengate-kafka 2>$null | Out-Null } catch {}
        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null
        Record-TC "TC-095" "FAIL" "" $_.Exception.Message
    }

    # =========================================================================
    # TC-096: Tier 3 Local NDJSON Replay (50 events, run twice -> exact 50 rows, 0 dup)
    # =========================================================================
    try {
        Reset-CleanState
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"

        $ndjsonFile = Join-Path $logsDir "tc096-fallback.ndjson"
        $lines = for ($i = 1; $i -le 50; $i++) {
            [PSCustomObject]@{
                schema_version = 1
                request_id = ("tc096-ndjson-{0:D2}" -f $i)
                api_key_id = 1
                model = "gpt-4o-mini-mock"
                status = "COMPLETED"
                prompt_tokens = 10
                completion_tokens = 10
                total_tokens = 20
                cost_micros = 1000
                latency_ms = 25
                is_stream = $false
                upstream_node = "primary"
                occurred_at = (Get-Date).ToUniversalTime().ToString("o")
            } | ConvertTo-Json -Compress
        }
        $lines | Set-Content -Path $ndjsonFile -Encoding UTF8

        # Replay 1st time
        & $replayNdjsonScript -NdjsonPath $ndjsonFile | Out-Null
        Wait-KafkaLagZero 60 | Out-Null
        $cnt1 = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs WHERE request_id LIKE 'tc096-ndjson-%';").Trim()

        # Replay 2nd time (idempotency check)
        & $replayNdjsonScript -NdjsonPath $ndjsonFile | Out-Null
        Wait-KafkaLagZero 60 | Out-Null
        $cnt2 = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs WHERE request_id LIKE 'tc096-ndjson-%';").Trim()
        $dbBal = [long](Exec-Sql "SELECT credit_balance_micros FROM api_keys WHERE id = 1;").Trim()
        $expectedBal = 10000000000L - (50L * 1000L)

        if ($cnt1 -eq 50 -and $cnt2 -eq 50 -and $dbBal -eq $expectedBal) {
            Record-TC "TC-096" "PASS" "NDJSON 50 events replayed x2: 1st=$cnt1, 2nd=$cnt2 (0 dup), api_key_id=1 ledger deducted exactly 50,000 micros"
        } else {
            Record-TC "TC-096" "FAIL" "cnt1=$cnt1 cnt2=$cnt2 dbBal=$dbBal expected=$expectedBal" "NDJSON replay count or idempotency failed"
        }
    } catch { Record-TC "TC-096" "FAIL" "" $_.Exception.Message }

    # =========================================================================
    # TC-097: failed_events DLQ Operational Replay (PENDING -> REPLAYED + usage_logs inserted)
    # =========================================================================
    try {
        # Inject poison event with nonexistent api_key_id=99999999
        $poisonObj = [PSCustomObject]@{
            schema_version = 1
            request_id = "tc097-dlq-poison-01"
            api_key_id = 99999999
            model = "gpt-4o-mini-mock"
            status = "COMPLETED"
            prompt_tokens = 12
            completion_tokens = 8
            total_tokens = 20
            cost_micros = 500
            latency_ms = 15
            is_stream = $false
            upstream_node = "primary"
            occurred_at = (Get-Date).ToUniversalTime().ToString("o")
        } | ConvertTo-Json -Compress
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        ("99999999|$poisonObj`n") | docker exec -i tokengate-kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic llm.usage.events --property "parse.key=true" --property "key.separator=|" 2>$null | Out-Null
        $ErrorActionPreference = $prev

        # Wait for poison event to land in failed_events with status='PENDING'
        $swDlq = [System.Diagnostics.Stopwatch]::StartNew()
        $pendingCnt = 0
        while ($swDlq.Elapsed.TotalSeconds -lt 45) {
            $pendingCnt = [int](Exec-Sql "SELECT COUNT(*) FROM failed_events WHERE status = 'PENDING' AND request_id = 'tc097-dlq-poison-01';").Trim()
            if ($pendingCnt -ge 1) { break }
            Start-Sleep -Seconds 1
        }

        & $replayDlqScript -OverrideApiKeyId 1 | Out-Null
        Wait-KafkaLagZero 60 | Out-Null

        $inserted = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs WHERE request_id = 'tc097-dlq-poison-01' AND api_key_id = 1;").Trim()
        $replayedStatus = [int](Exec-Sql "SELECT COUNT(*) FROM failed_events WHERE status = 'REPLAYED' AND resolved_at IS NOT NULL AND request_id = 'tc097-dlq-poison-01';").Trim()
        Kill-Proc $bw; $bw = $null

        if ($pendingCnt -ge 1 -and $inserted -eq 1 -and $replayedStatus -ge 1) {
            Record-TC "TC-097" "PASS" "DLQ poison landed PENDING=$pendingCnt -> replayed with api_key_id=1 -> usage_logs=$inserted, failed_events REPLAYED+resolved_at=$replayedStatus"
        } else {
            Record-TC "TC-097" "FAIL" "pending=$pendingCnt inserted=$inserted replayed=$replayedStatus" "DLQ operational replay failed"
        }
    } catch { Kill-Proc $bw; $bw = $null; Record-TC "TC-097" "FAIL" "" $_.Exception.Message }

    # =========================================================================
    # TC-098, TC-099, TC-100: Redis FLUSHDB DR, Prometheus Audit & Final 1,002-Account Reconciliation
    # =========================================================================
    try {
        Reset-CleanState
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"

        # Pre-FLUSHDB traffic (100 reqs)
        for ($i = 1; $i -le 100; $i++) {
            $k = if ($i % 5 -eq 0) { "tg_bench_hot_01" } else { "tg_bench_user_{0:D4}" -f (($i % 50) + 1) }
            Send-Req $k "pre-flush-$i" | Out-Null
        }
        Wait-KafkaLagZero 60 | Out-Null

        # Simulate total Redis wipe (DR)
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        docker exec tokengate-redis redis-cli FLUSHDB 2>$null | Out-Null
        $ErrorActionPreference = $prev

        # Post-FLUSHDB traffic (200 reqs)
        $postOk = 0
        for ($i = 1; $i -le 200; $i++) {
            $k = if ($i % 5 -eq 0) { "tg_bench_hot_01" } else { "tg_bench_user_{0:D4}" -f (($i % 50) + 1) }
            if ((Send-Req $k "post-flush-$i") -eq 200) { $postOk++ }
        }
        Wait-KafkaLagZero 60 | Out-Null
        $rec98 = Invoke-Reconcile "tc098-dr"
        $cnt98 = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs;").Trim()

        if ($postOk -eq 200 -and $cnt98 -eq 300 -and $rec98.ok) {
            Record-TC "TC-098" "PASS" "Redis FLUSHDB DR: pre=100 + post=$postOk/200 -> usage_logs=$cnt98, auto re-hydrated 1,002 accounts 0 micros drift"
        } else {
            Record-TC "TC-098" "FAIL" "postOk=$postOk/200 cnt=$cnt98 rec=$($rec98.ok)" "Redis FLUSHDB DR failed"
        }

        # --- TC-099: Prometheus & Actuator Custom Metrics Audit (7 metric families) ---
        try {
            # Prime 1 cacheable request + 1 SSE request so all custom metric families are registered
            $cacheBody = '{"model":"gpt-4o-mini-mock","messages":[{"role":"user","content":"tc099-cache-probe"}],"max_tokens":16,"temperature":0.0,"stream":false,"mock_options":{"delay_ms":5}}'
            Invoke-WebRequest -Uri "http://localhost:8080/v1/chat/completions" -Method Post -ContentType "application/json" -Headers @{ Authorization = "Bearer tg_bench_user_0099" } -Body $cacheBody -UseBasicParsing | Out-Null
            Invoke-WebRequest -Uri "http://localhost:8080/v1/chat/completions" -Method Post -ContentType "application/json" -Headers @{ Authorization = "Bearer tg_bench_user_0099" } -Body $cacheBody -UseBasicParsing | Out-Null
            $sseBody = '{"model":"gpt-4o-mini-mock","messages":[{"role":"user","content":"tc099-sse-probe"}],"max_tokens":6,"temperature":0.7,"stream":true,"mock_options":{"delay_ms":5,"token_interval_ms":5}}'
            Invoke-WebRequest -Uri "http://localhost:8080/v1/chat/completions" -Method Post -ContentType "application/json" -Headers @{ Authorization = "Bearer tg_bench_user_0099"; Accept = "text/event-stream, application/json" } -Body $sseBody -UseBasicParsing | Out-Null
            Wait-KafkaLagZero 60 | Out-Null

            # Wait 6s for Prometheus 5s scrape interval
            Start-Sleep -Seconds 6
            $targetsResp = (Invoke-WebRequest -Uri "http://localhost:9090/api/v1/targets" -UseBasicParsing -TimeoutSec 5).Content | ConvertFrom-Json
            $activeTargets = $targetsResp.data.activeTargets
            $upJobs = @($activeTargets | Where-Object { $_.health -eq "up" } | ForEach-Object { $_.labels.job })

            $gwProm = Get-PromContent 8080
            $bwProm = Get-PromContent 8081
            $allProm = $gwProm + "`n" + $bwProm
            $families = @{
                prompt_cache   = ($allProm -match "tokengate_prompt_cache_")
                sse            = ($allProm -match "tokengate_sse_")
                circuitbreaker = ($allProm -match "tokengate_circuitbreaker_")
                kafka_fallback = ($allProm -match "tokengate_kafka_fallback_|tokengate_kafka_publish_")
                billing        = ($allProm -match "tokengate_billing_")
                hikaricp       = ($allProm -match "hikaricp_connections_")
                jvm            = ($allProm -match "jvm_memory_used_bytes")
            }
            $missing = @($families.Keys | Where-Object { -not $families[$_] })
            $allUp = ($upJobs -contains "gateway-api" -and $upJobs -contains "billing-worker" -and $upJobs -contains "mock-llm")

            if ($allUp -and $missing.Count -eq 0) {
                Record-TC "TC-099" "PASS" "Prometheus targets UP=[$($upJobs -join ',')], all 7 metric families verified present"
            } else {
                Record-TC "TC-099" "FAIL" "upJobs=[$($upJobs -join ',')] missing=[$($missing -join ',')]" "Missing Prometheus target or custom metric family"
            }
        } catch { Record-TC "TC-099" "FAIL" "" $_.Exception.Message }

        # --- TC-100: Final 1,002-Account Balance Reconciliation ---
        Wait-KafkaLagZero 60 | Out-Null
        $rec100 = Invoke-Reconcile "tc100-final-audit"
        if ($rec100.ok) {
            Record-TC "TC-100" "PASS" "Final 1,002-account audit: $($rec100.raw)"
        } else {
            Record-TC "TC-100" "FAIL" "$($rec100.raw)" "Final 1,002-account reconciliation failed"
        }

        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null
    } catch {
        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null
        Record-TC "TC-098" "FAIL" "" $_.Exception.Message
    }

} finally {
    Kill-Proc $gw; Kill-Proc $bw; Kill-Proc $mock1; Kill-Proc $mock2
}

$outDir = Split-Path -Parent $OutputJsonPath
New-Item -ItemType Directory -Force -Path $outDir | Out-Null
$results | ConvertTo-Json -Depth 4 | Set-Content -Path $OutputJsonPath -Encoding UTF8
$pass = ($results | Where-Object { $_.status -eq "PASS" }).Count
Write-Host "=== SUITE C COMPLETE: $pass / $($results.Count) PASS -> $OutputJsonPath ==="
