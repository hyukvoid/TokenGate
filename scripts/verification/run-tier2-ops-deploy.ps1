<#
.SYNOPSIS
    Tier 2 Suite B: Operations, Deployment, Graceful Shutdown & Online DDL Verification (TC-081 ~ TC-090).
#>
param(
    [string]$OutputJsonPath = "c:\TokenGate\load-test\results\verification\tier2-suiteB.json"
)

$ErrorActionPreference = "Stop"

$javaExe = "C:\Users\user\.gradle\jdks\eclipse_adoptium-25-amd64-windows.2\bin\java.exe"
$root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$mockJar = Join-Path $root "mock-llm\build\libs\mock-llm-0.1.0-SNAPSHOT.jar"
$gwJar = Join-Path $root "gateway-api\build\libs\gateway-api-0.1.0-SNAPSHOT.jar"
$bwJar = Join-Path $root "billing-worker\build\libs\billing-worker-0.1.0-SNAPSHOT.jar"
$reconcileScript = Join-Path $root "scripts\reconcile-balances.ps1"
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

function Wait-KafkaLagZero([int]$timeoutSec = 90) {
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

function Invoke-Reconcile([string]$label) {
    $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    $out = & $reconcileScript -Label $label 2>&1
    $code = $LASTEXITCODE
    $ErrorActionPreference = $prev
    return [PSCustomObject]@{ ok = ($code -eq 0); raw = ($out -join " ") }
}

function Trigger-GracefulShutdown([int]$port, $proc, [int]$waitSec = 35) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    try {
        Invoke-WebRequest -Uri "http://localhost:$port/actuator/shutdown" -Method Post -UseBasicParsing -TimeoutSec 5 | Out-Null
    } catch {}
    $exited = $proc.WaitForExit($waitSec * 1000)
    $sw.Stop()
    if (-not $exited) {
        try { taskkill /PID $proc.Id /T /F | Out-Null } catch {}
    }
    return [PSCustomObject]@{ exited = $exited; exitCode = $(if ($exited) { $proc.ExitCode } else { -1 }); sec = [math]::Round($sw.Elapsed.TotalSeconds, 2) }
}

function Kill-Proc($p) {
    if ($p -and !$p.HasExited) { try { taskkill /PID $p.Id /T /F | Out-Null } catch {} }
}

function Send-Req([int]$port, [string]$key, [string]$prompt, [string]$customReqId = "", [int]$maxTokens = 16, [double]$temp = 0.7) {
    $body = @{
        model = "gpt-4o-mini-mock"
        messages = @(@{ role = "user"; content = $prompt })
        max_tokens = $maxTokens
        temperature = $temp
        stream = $false
        mock_options = @{ delay_ms = 5 }
    } | ConvertTo-Json -Depth 4
    $headers = @{ Authorization = "Bearer $key" }
    if ($customReqId) { $headers["X-Request-Id"] = $customReqId }
    try {
        $r = Invoke-WebRequest -Uri "http://localhost:$port/v1/chat/completions" -Method Post -ContentType "application/json" -Headers $headers -Body $body -TimeoutSec 20 -UseBasicParsing
        return [PSCustomObject]@{ status = $r.StatusCode; reqId = $r.Headers["X-Request-Id"]; body = $r.Content }
    } catch [System.Net.WebException] {
        $code = if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode } else { 0 }
        return [PSCustomObject]@{ status = $code; reqId = ""; body = $_.Exception.Message }
    } catch {
        return [PSCustomObject]@{ status = 0; reqId = ""; body = $_.Exception.Message }
    }
}

function Run-K6Summary([string]$scriptName, [hashtable]$envs, [string]$summaryFile) {
    $envArgs = @("-e", "BASE_URL=http://host.docker.internal:8080")
    foreach ($k in $envs.Keys) { $envArgs += @("-e", "$k=$($envs[$k])") }
    $cmd = @("run", "--rm", "--add-host=host.docker.internal:host-gateway", "-v", "${root}\load-test:/scripts") + $envArgs + @("grafana/k6:latest", "run", "--summary-export=/scripts/results/verification/$summaryFile", "/scripts/scripts/$scriptName")
    $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    & docker @cmd 2>&1 | Out-Null
    $ErrorActionPreference = $prev
    $fullPath = Join-Path $root "load-test\results\verification\$summaryFile"
    if (Test-Path $fullPath) { return (Get-Content $fullPath -Raw | ConvertFrom-Json) }
    return $null
}

$mock1 = $null; $mock2 = $null; $gw = $null; $gw2 = $null; $bw = $null; $bw2 = $null
try {
    $mock1 = Start-Process -FilePath $javaExe -ArgumentList "-Xms256m","-Xmx256m","-jar",$mockJar,"--server.port=8090" -NoNewWindow -PassThru
    $mock2 = Start-Process -FilePath $javaExe -ArgumentList "-Xms256m","-Xmx256m","-jar",$mockJar,"--server.port=8091" -NoNewWindow -PassThru
    Wait-Health "http://localhost:8090/actuator/health"
    Wait-Health "http://localhost:8091/actuator/health"

    # =========================================================================
    # TC-081: gateway-api Graceful Shutdown under 100 RPS JSON load
    # =========================================================================
    try {
        Reset-CleanState
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual","--management.endpoints.web.exposure.include=health,info,metrics,prometheus,shutdown","--management.endpoint.shutdown.access=unrestricted" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"
        Send-Req 8080 "tg_bench_user_0001" "tc081-warm" | Out-Null

        $k6Job = Start-Job -ScriptBlock {
            param($r)
            docker run --rm --add-host=host.docker.internal:host-gateway -v "${r}\load-test:/scripts" -e BASE_URL=http://host.docker.internal:8080 -e RATE=100 -e DURATION=12s grafana/k6:latest run --summary-export=/scripts/results/verification/tc081-k6.json /scripts/scripts/tier2-rate-load.js 2>&1 | Out-Null
        } -ArgumentList $root

        Start-Sleep -Seconds 5
        $sd = Trigger-GracefulShutdown 8080 $gw 35
        $gw = $null
        $k6Job | Wait-Job -Timeout 30 | Out-Null; $k6Job | Remove-Job -Force

        $lagSec = Wait-KafkaLagZero 60
        $sum = Get-Content (Join-Path $root "load-test\results\verification\tc081-k6.json") -Raw | ConvertFrom-Json
        $c200 = if ($sum.metrics.tokengate_http_200) { [int]$sum.metrics.tokengate_http_200.count } else { 0 }
        $c500 = if ($sum.metrics.tokengate_http_500) { [int]$sum.metrics.tokengate_http_500.count } else { 0 }
        $dbCnt = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs;").Trim()
        $rec = Invoke-Reconcile "tc081"
        Kill-Proc $bw; $bw = $null

        if ($sd.exited -and $c500 -eq 0 -and $dbCnt -eq ($c200 + 1) -and $rec.ok) {
            Record-TC "TC-081" "PASS" "Graceful exit=$($sd.sec)s, 200=$c200, 500=$c500, DB=$dbCnt (incl 1 warm), reconcile=0 drift"
        } else {
            Record-TC "TC-081" "FAIL" "exited=$($sd.exited)($($sd.sec)s) 200=$c200 500=$c500 DB=$dbCnt rec=$($rec.ok)" "Graceful shutdown lost requests or had balance drift"
        }
    } catch { Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null; Record-TC "TC-081" "FAIL" "" $_.Exception.Message }

    # =========================================================================
    # TC-082: gateway-api Graceful Shutdown with 100 active long SSE connections
    # =========================================================================
    try {
        Reset-CleanState
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual","--management.endpoints.web.exposure.include=health,info,metrics,prometheus,shutdown","--management.endpoint.shutdown.access=unrestricted" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"

        # 100 concurrent SSE connections lasting ~12s each (max_tokens=120, interval=100ms)
        $sseJob = Start-Job -ScriptBlock {
            param($r)
            docker run --rm --add-host=host.docker.internal:host-gateway -v "${r}\load-test:/scripts" -e BASE_URL=http://host.docker.internal:8080 -e TARGET_VUS=100 -e HOLD_DURATION=12s -e MAX_TOKENS=120 -e TOKEN_INTERVAL_MS=100 grafana/k6:latest run /scripts/scripts/04-sse-concurrency.js 2>&1 | Out-Null
        } -ArgumentList $root

        # Wait until SSE connections are actively established (~10s into ramp)
        Start-Sleep -Seconds 10
        $activeBefore = 0
        try {
            $m = (Invoke-WebRequest -Uri "http://localhost:8080/actuator/prometheus" -UseBasicParsing -TimeoutSec 3).Content
            if ($m -match 'tokengate_sse_active_connections\{[^\}]*\}\s+([0-9.eE+-]+)') { $activeBefore = [int][double]$Matches[1] }
        } catch {}

        $sd = Trigger-GracefulShutdown 8080 $gw 35
        $gw = $null
        $sseJob | Wait-Job -Timeout 40 | Out-Null; $sseJob | Remove-Job -Force

        $lagSec = Wait-KafkaLagZero 60
        $dbCnt = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs;").Trim()
        $rec = Invoke-Reconcile "tc082"
        Kill-Proc $bw; $bw = $null

        if ($sd.exited -and $activeBefore -ge 20 -and $dbCnt -gt 0 -and $rec.ok) {
            Record-TC "TC-082" "PASS" "active_sse_at_shutdown=$activeBefore, drained in $($sd.sec)s, usage_logs=$dbCnt, reconcile=0 drift"
        } else {
            Record-TC "TC-082" "FAIL" "exited=$($sd.exited)($($sd.sec)s) active=$activeBefore DB=$dbCnt rec=$($rec.ok)" "SSE graceful shutdown failed or leaked credit balance"
        }
    } catch { Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null; Record-TC "TC-082" "FAIL" "" $_.Exception.Message }

    # =========================================================================
    # TC-083: billing-worker Graceful Shutdown during active consumption
    # =========================================================================
    try {
        Reset-CleanState
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk","--management.endpoints.web.exposure.include=health,info,metrics,prometheus,shutdown","--management.endpoint.shutdown.access=unrestricted" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"

        $k6Job = Start-Job -ScriptBlock {
            param($r)
            docker run --rm --add-host=host.docker.internal:host-gateway -v "${r}\load-test:/scripts" -e BASE_URL=http://host.docker.internal:8080 -e RATE=150 -e DURATION=12s grafana/k6:latest run --summary-export=/scripts/results/verification/tc083-k6.json /scripts/scripts/tier2-rate-load.js 2>&1 | Out-Null
        } -ArgumentList $root

        Start-Sleep -Seconds 6
        $sd = Trigger-GracefulShutdown 8081 $bw 35
        $bw = $null
        $k6Job | Wait-Job -Timeout 30 | Out-Null; $k6Job | Remove-Job -Force

        # Restart billing-worker to consume remaining messages cleanly
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        $lagSec = Wait-KafkaLagZero 60

        $sum = Get-Content (Join-Path $root "load-test\results\verification\tc083-k6.json") -Raw | ConvertFrom-Json
        $c200 = [int]$sum.metrics.tokengate_http_200.count
        $dbCnt = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs;").Trim()
        $rec = Invoke-Reconcile "tc083"
        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null

        if ($sd.exited -and $c200 -gt 0 -and $dbCnt -eq $c200 -and $rec.ok) {
            Record-TC "TC-083" "PASS" "Worker graceful exit=$($sd.sec)s, HTTP 200=$c200, DB=$dbCnt (0 dup/loss), reconcile=0 drift"
        } else {
            Record-TC "TC-083" "FAIL" "exited=$($sd.exited) 200=$c200 DB=$dbCnt rec=$($rec.ok)" "Worker graceful shutdown lost or duplicated events"
        }
    } catch { Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null; Record-TC "TC-083" "FAIL" "" $_.Exception.Message }

    # =========================================================================
    # TC-084: billing-worker SIGKILL under 200 RPS -> restart -> 0 dup/loss
    # =========================================================================
    try {
        Reset-CleanState
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"

        $k6Job = Start-Job -ScriptBlock {
            param($r)
            docker run --rm --add-host=host.docker.internal:host-gateway -v "${r}\load-test:/scripts" -e BASE_URL=http://host.docker.internal:8080 -e RATE=200 -e DURATION=15s grafana/k6:latest run --summary-export=/scripts/results/verification/tc084-k6.json /scripts/scripts/tier2-rate-load.js 2>&1 | Out-Null
        } -ArgumentList $root

        Start-Sleep -Seconds 6
        Kill-Proc $bw; $bw = $null
        Start-Sleep -Seconds 5
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        $k6Job | Wait-Job -Timeout 30 | Out-Null; $k6Job | Remove-Job -Force

        $lagSec = Wait-KafkaLagZero 60
        $sum = Get-Content (Join-Path $root "load-test\results\verification\tc084-k6.json") -Raw | ConvertFrom-Json
        $c200 = [int]$sum.metrics.tokengate_http_200.count
        $dbCnt = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs;").Trim()
        $rec = Invoke-Reconcile "tc084"
        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null

        if ($c200 -gt 0 -and $dbCnt -eq $c200 -and $rec.ok) {
            Record-TC "TC-084" "PASS" "SIGKILL at 200 RPS + 5s restart: HTTP 200=$c200, DB=$dbCnt (0 dup/loss), reconcile=0 drift"
        } else {
            Record-TC "TC-084" "FAIL" "200=$c200 DB=$dbCnt rec=$($rec.ok)" "SIGKILL caused duplicate or lost billing events"
        }
    } catch { Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null; Record-TC "TC-084" "FAIL" "" $_.Exception.Message }

    # =========================================================================
    # TC-085: 2 billing-workers (3+3 partitions) -> kill 1 -> rebalance (6+0)
    # =========================================================================
    try {
        Reset-CleanState
        $bw  = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk","--server.port=8081" -NoNewWindow -PassThru
        $bw2 = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk","--server.port=8082" -NoNewWindow -PassThru
        $gw  = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8082/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"
        Start-Sleep -Seconds 3

        $k6Job = Start-Job -ScriptBlock {
            param($r)
            docker run --rm --add-host=host.docker.internal:host-gateway -v "${r}\load-test:/scripts" -e BASE_URL=http://host.docker.internal:8080 -e RATE=100 -e DURATION=18s grafana/k6:latest run --summary-export=/scripts/results/verification/tc085-k6.json /scripts/scripts/tier2-rate-load.js 2>&1 | Out-Null
        } -ArgumentList $root

        Start-Sleep -Seconds 7
        Kill-Proc $bw2; $bw2 = $null
        $k6Job | Wait-Job -Timeout 30 | Out-Null; $k6Job | Remove-Job -Force

        $lagSec = Wait-KafkaLagZero 60
        $sum = Get-Content (Join-Path $root "load-test\results\verification\tc085-k6.json") -Raw | ConvertFrom-Json
        $c200 = [int]$sum.metrics.tokengate_http_200.count
        $dbCnt = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs;").Trim()
        $rec = Invoke-Reconcile "tc085"
        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null

        if ($c200 -gt 0 -and $dbCnt -eq $c200 -and $rec.ok -and $lagSec -ge 0) {
            Record-TC "TC-085" "PASS" "2->1 worker rebalance: HTTP 200=$c200, DB=$dbCnt (0 dup/loss), Lag 0 in ${lagSec}s, reconcile=0 drift"
        } else {
            Record-TC "TC-085" "FAIL" "200=$c200 DB=$dbCnt lag=${lagSec}s rec=$($rec.ok)" "Rebalance caused loss or mismatch"
        }
    } catch { Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null; Kill-Proc $bw2; $bw2 = $null; Record-TC "TC-085" "FAIL" "" $_.Exception.Message }

    # =========================================================================
    # TC-086: Online DDL (ALGORITHM=INPLACE, LOCK=NONE) on 200,000+ rows under 100 RPS
    # =========================================================================
    try {
        Reset-CleanState
        Write-Host "Seeding 200,000 synthetic rows into usage_logs for TC-086 Online DDL..."
        $seedSql = @"
INSERT INTO usage_logs (request_id, api_key_id, model, prompt_tokens, completion_tokens, total_tokens, cost_micros, latency_ms, status, is_cache_hit, is_stream, created_at)
WITH RECURSIVE d AS (SELECT 0 AS n UNION ALL SELECT n+1 FROM d WHERE n < 9)
SELECT
    CONCAT('seed-ddl-', (a.n*100000 + b.n*10000 + c.n*1000 + e.n*100 + f.n*10 + g.n)),
    1,
    'gpt-4o-mini-mock',
    10, 10, 20, 0, 15, 'FAILED', 0, 0, NOW(3)
FROM (SELECT 0 AS n UNION ALL SELECT 1) a
CROSS JOIN d b CROSS JOIN d c CROSS JOIN d e CROSS JOIN d f CROSS JOIN d g;
"@
        Exec-Sql $seedSql | Out-Null
        $seededCnt = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs;").Trim()

        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"

        $k6Job = Start-Job -ScriptBlock {
            param($r)
            docker run --rm --add-host=host.docker.internal:host-gateway -v "${r}\load-test:/scripts" -e BASE_URL=http://host.docker.internal:8080 -e RATE=100 -e DURATION=25s grafana/k6:latest run --summary-export=/scripts/results/verification/tc086-k6.json /scripts/scripts/tier2-rate-load.js 2>&1 | Out-Null
        } -ArgumentList $root

        Start-Sleep -Seconds 5
        $ddlSw = [System.Diagnostics.Stopwatch]::StartNew()
        Exec-Sql "ALTER TABLE usage_logs ADD INDEX idx_usage_logs_status_created (status, created_at), ALGORITHM=INPLACE, LOCK=NONE;" | Out-Null
        $ddlSw.Stop()
        $ddlMs = $ddlSw.ElapsedMilliseconds
        $idxExists = (Exec-Sql "SHOW INDEX FROM usage_logs WHERE Key_name = 'idx_usage_logs_status_created';") -join ""
        Exec-Sql "ALTER TABLE usage_logs DROP INDEX idx_usage_logs_status_created, ALGORITHM=INPLACE, LOCK=NONE;" | Out-Null

        $k6Job | Wait-Job -Timeout 40 | Out-Null; $k6Job | Remove-Job -Force
        $lagSec = Wait-KafkaLagZero 60

        $sum = Get-Content (Join-Path $root "load-test\results\verification\tc086-k6.json") -Raw | ConvertFrom-Json
        $c200 = [int]$sum.metrics.tokengate_http_200.count
        $c500 = if ($sum.metrics.tokengate_http_500) { [int]$sum.metrics.tokengate_http_500.count } else { 0 }
        $c503 = if ($sum.metrics.tokengate_http_503) { [int]$sum.metrics.tokengate_http_503.count } else { 0 }
        $cOth = if ($sum.metrics.tokengate_http_other) { [int]$sum.metrics.tokengate_http_other.count } else { 0 }
        $cErr = $c500 + $c503 + $cOth
        $finalDbCnt = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs;").Trim()
        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null

        if ($seededCnt -ge 200000 -and $idxExists -match "idx_usage_logs_status_created" -and $cErr -eq 0 -and $finalDbCnt -eq ($seededCnt + $c200) -and $lagSec -ge 0) {
            Record-TC "TC-086" "PASS" "rows=$seededCnt, Online ADD INDEX took ${ddlMs}ms under 100 RPS: HTTP 200=$c200, err=0%, DB=$finalDbCnt, DROP INDEX ok"
        } else {
            Record-TC "TC-086" "FAIL" "seeded=$seededCnt ddlMs=$ddlMs 200=$c200 err=$cErr db=$finalDbCnt lag=$lagSec" "Online DDL disrupted traffic or lost rows"
        }
    } catch {
        try { Exec-Sql "ALTER TABLE usage_logs DROP INDEX idx_usage_logs_status_created;" | Out-Null } catch {}
        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null
        Record-TC "TC-086" "FAIL" "" $_.Exception.Message
    }

    # =========================================================================
    # TC-087 & TC-088: Phase 2 -> Phase 3 Cutover & Phase 3 -> Phase 2 Rollback
    # =========================================================================
    try {
        Reset-CleanState
        # Stage A: Phase 2 (200 reqs)
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase2" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8080/actuator/health"
        for ($i = 1; $i -le 150; $i++) {
            $k = if ($i % 5 -eq 0) { "tg_bench_hot_01" } else { "tg_bench_user_{0:D4}" -f (($i % 40) + 1) }
            Send-Req 8080 $k "p2-cutover-$i" | Out-Null
        }
        Start-Sleep -Seconds 12
        Kill-Proc $gw; $gw = $null
        $recA = Invoke-Reconcile "tc087-p2"

        # Stage B: Cutover to Phase 3 (150 reqs)
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase3" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"
        for ($i = 1; $i -le 150; $i++) {
            $k = if ($i % 5 -eq 0) { "tg_bench_hot_01" } else { "tg_bench_user_{0:D4}" -f (($i % 40) + 1) }
            Send-Req 8080 $k "p3-cutover-$i" | Out-Null
        }
        Wait-KafkaLagZero 60 | Out-Null
        $recB = Invoke-Reconcile "tc087-p3"
        if ($recA.ok -and $recB.ok) {
            Record-TC "TC-087" "PASS" "Phase 2(150) -> Phase 3(150) live cutover: 1,002 accounts 0 micros drift"
        } else {
            Record-TC "TC-087" "FAIL" "recA=$($recA.ok) recB=$($recB.ok)" "Cutover balance mismatch"
        }

        # Stage C: Rollback to Phase 2 (100 reqs)
        Kill-Proc $gw; $gw = $null
        Wait-KafkaLagZero 60 | Out-Null
        Kill-Proc $bw; $bw = $null

        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase2" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8080/actuator/health"
        for ($i = 1; $i -le 100; $i++) {
            $k = if ($i % 5 -eq 0) { "tg_bench_hot_01" } else { "tg_bench_user_{0:D4}" -f (($i % 40) + 1) }
            Send-Req 8080 $k "p2-rollback-$i" | Out-Null
        }
        Start-Sleep -Seconds 12
        Kill-Proc $gw; $gw = $null
        $recC = Invoke-Reconcile "tc088-rollback"
        $cnt88 = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs;").Trim()
        if ($recC.ok -and $cnt88 -eq 400) {
            Record-TC "TC-088" "PASS" "Phase 3 -> Phase 2 live rollback(100): total usage_logs=$cnt88, 1,002 accounts 0 micros drift"
        } else {
            Record-TC "TC-088" "FAIL" "recC=$($recC.ok) cnt=$cnt88" "Rollback balance or log count mismatch"
        }
    } catch { Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null; Record-TC "TC-087" "FAIL" "" $_.Exception.Message; Record-TC "TC-088" "FAIL" "" $_.Exception.Message }

    # =========================================================================
    # TC-089: Horizontal Scaling — 2 gateway-api instances (:8080 & :8082) on same tight-budget key
    # =========================================================================
    try {
        Reset-CleanState
        $bw  = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw  = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual","--server.port=8080" -NoNewWindow -PassThru
        $gw2 = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual","--server.port=8082" -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"
        Wait-Health "http://localhost:8082/actuator/health"

        # Probe 1 request on tg_bench_user_0089 to get exact cost_micros
        Send-Req 8080 "tg_bench_user_0089" "exact-budget-probe" "" 16 0.7 | Out-Null
        Wait-KafkaLagZero 60 | Out-Null
        $rowInfo = (Exec-Sql "SELECT api_key_id, cost_micros FROM usage_logs ORDER BY id DESC LIMIT 1;").Trim() -split "`t"
        $kId = [long]$rowInfo[0]
        $unitCost = [long]$rowInfo[1]
        $budget = $unitCost * 10L
        Exec-Sql "UPDATE api_keys SET credit_balance_micros = $budget WHERE id = $kId;" | Out-Null
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        docker exec tokengate-redis redis-cli SET "tg:apikey:credit:$kId" "$budget" 2>$null | Out-Null
        $ErrorActionPreference = $prev

        # Fire 50 parallel requests split across :8080 (25) and :8082 (25)
        $jobs = 1..50 | ForEach-Object {
            $targetPort = if ($_ % 2 -eq 0) { 8080 } else { 8082 }
            Start-Job -ScriptBlock {
                param($p, $idx)
                $b = '{"model":"gpt-4o-mini-mock","messages":[{"role":"user","content":"exact-budget-probe"}],"max_tokens":16,"temperature":0.7,"stream":false,"mock_options":{"delay_ms":5}}'
                try {
                    $r = Invoke-WebRequest -Uri "http://localhost:$p/v1/chat/completions" -Method Post -ContentType "application/json" -Headers @{ Authorization = "Bearer tg_bench_user_0089" } -Body $b -TimeoutSec 20 -UseBasicParsing
                    return $r.StatusCode
                } catch [System.Net.WebException] {
                    if ($_.Exception.Response) { return [int]$_.Exception.Response.StatusCode } else { return 0 }
                } catch { return 0 }
            } -ArgumentList $targetPort, $_
        }
        $codes = $jobs | Wait-Job | Receive-Job; $jobs | Remove-Job
        $c200 = ($codes | Where-Object { $_ -eq 200 }).Count
        $c402 = ($codes | Where-Object { $_ -eq 402 }).Count
        Wait-KafkaLagZero 60 | Out-Null
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        $redisBal = [long](docker exec tokengate-redis redis-cli GET "tg:apikey:credit:$kId" 2>$null).Trim()
        $ErrorActionPreference = $prev
        $dbBal = [long](Exec-Sql "SELECT credit_balance_micros FROM api_keys WHERE id = $kId;").Trim()
        Kill-Proc $gw2; $gw2 = $null

        if ($c200 -eq 10 -and $c402 -eq 40 -and $redisBal -eq 0L -and $dbBal -eq 0L) {
            Record-TC "TC-089" "PASS" "2 instances (:8080+:8082) x 50 concurrent: 200=$c200, 402=$c402, redisBal=$redisBal, dbBal=$dbBal (0 overdraft)"
        } else {
            Record-TC "TC-089" "FAIL" "200=$c200 402=$c402 redisBal=$redisBal dbBal=$dbBal" "Horizontal scaling overdraft or mismatch"
        }
    } catch { Kill-Proc $gw2; $gw2 = $null; Record-TC "TC-089" "FAIL" "" $_.Exception.Message }

    # =========================================================================
    # TC-090: X-Request-Id E2E Traceability (HTTP -> MDC JSON Log -> Kafka -> MySQL)
    # =========================================================================
    try {
        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null
        Reset-CleanState
        $gwLog = Join-Path $logsDir "tc090-gw.log"
        if (Test-Path $gwLog) { Remove-Item $gwLog -Force }
        $bw = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
        $gw = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual" -RedirectStandardOutput $gwLog -NoNewWindow -PassThru
        Wait-Health "http://localhost:8081/actuator/health"
        Wait-Health "http://localhost:8080/actuator/health"

        $hdrMatches = 0
        $expectedIds = @()
        for ($i = 1; $i -le 10; $i++) {
            $rid = "e2e-trace-tc090-{0:D2}" -f $i
            $expectedIds += $rid
            $res = Send-Req 8080 "tg_bench_user_0090" "trace-$i" $rid
            if ($res.status -eq 200 -and $res.reqId -eq $rid) { $hdrMatches++ }
        }
        Wait-KafkaLagZero 60 | Out-Null

        $dbMatches = [int](Exec-Sql "SELECT COUNT(*) FROM usage_logs WHERE request_id LIKE 'e2e-trace-tc090-%';").Trim()
        $logText = Get-Content $gwLog -Raw
        $mdcMatches = 0
        foreach ($rid in $expectedIds) {
            if ($logText -match [regex]::Escape("""request_id"":""$rid""")) { $mdcMatches++ }
        }

        # Verify presence in Kafka topic directly (read recent messages with 5s timeout)
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        $kafkaMsgs = docker exec tokengate-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic llm.usage.events --from-beginning --timeout-ms 4000 2>$null
        $ErrorActionPreference = $prev
        $kafkaText = $kafkaMsgs -join "`n"
        $kafkaMatches = 0
        foreach ($rid in $expectedIds) {
            if ($kafkaText.Contains($rid)) { $kafkaMatches++ }
        }

        Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null

        if ($hdrMatches -eq 10 -and $mdcMatches -eq 10 -and $kafkaMatches -eq 10 -and $dbMatches -eq 10) {
            Record-TC "TC-090" "PASS" "E2E X-Request-Id match: HTTP=$hdrMatches/10, MDC=$mdcMatches/10, Kafka=$kafkaMatches/10, MySQL=$dbMatches/10"
        } else {
            Record-TC "TC-090" "FAIL" "HTTP=$hdrMatches/10 MDC=$mdcMatches/10 Kafka=$kafkaMatches/10 MySQL=$dbMatches/10" "Incomplete E2E traceability"
        }
    } catch { Kill-Proc $gw; $gw = $null; Kill-Proc $bw; $bw = $null; Record-TC "TC-090" "FAIL" "" $_.Exception.Message }

} finally {
    Kill-Proc $gw; Kill-Proc $gw2; Kill-Proc $bw; Kill-Proc $bw2; Kill-Proc $mock1; Kill-Proc $mock2
}

$outDir = Split-Path -Parent $OutputJsonPath
New-Item -ItemType Directory -Force -Path $outDir | Out-Null
$results | ConvertTo-Json -Depth 4 | Set-Content -Path $OutputJsonPath -Encoding UTF8
$pass = ($results | Where-Object { $_.status -eq "PASS" }).Count
Write-Host "=== SUITE B COMPLETE: $pass / $($results.Count) PASS -> $OutputJsonPath ==="
