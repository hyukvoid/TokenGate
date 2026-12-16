<#
.SYNOPSIS
    Tier 2 Suite A: Toxiproxy Network Hell Verification (TC-071 ~ TC-080).
#>
param(
    [string]$OutputJsonPath = "c:\TokenGate\load-test\results\verification\tier2-suiteA.json"
)

$ErrorActionPreference = "Stop"

$javaExe = "C:\Users\user\.gradle\jdks\eclipse_adoptium-25-amd64-windows.2\bin\java.exe"
$root = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$mockJar = Join-Path $root "mock-llm\build\libs\mock-llm-0.1.0-SNAPSHOT.jar"
$gwJar = Join-Path $root "gateway-api\build\libs\gateway-api-0.1.0-SNAPSHOT.jar"
$bwJar = Join-Path $root "billing-worker\build\libs\billing-worker-0.1.0-SNAPSHOT.jar"
$toxiApi = "http://localhost:8474"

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

function Setup-Proxies {
    foreach ($name in @("mock_primary", "redis_proxy", "mysql_proxy")) {
        try { Invoke-WebRequest -Uri "$toxiApi/proxies/$name" -Method Delete -UserAgent "tokengate-cli/1.0" -UseBasicParsing | Out-Null } catch {}
    }
    $proxies = @(
        @{ name = "mock_primary"; listen = "0.0.0.0:18090"; upstream = "host.docker.internal:8090"; enabled = $true },
        @{ name = "redis_proxy";  listen = "0.0.0.0:16379"; upstream = "redis:6379"; enabled = $true },
        @{ name = "mysql_proxy";  listen = "0.0.0.0:13306"; upstream = "mysql:3306"; enabled = $true }
    )
    foreach ($p in $proxies) {
        Invoke-WebRequest -Uri "$toxiApi/proxies" -Method Post -ContentType "application/json" -UserAgent "tokengate-cli/1.0" -Body ($p | ConvertTo-Json) -UseBasicParsing | Out-Null
    }
}

function Add-Toxic([string]$proxy, [hashtable]$toxic) {
    Invoke-WebRequest -Uri "$toxiApi/proxies/$proxy/toxics" -Method Post -ContentType "application/json" -UserAgent "tokengate-cli/1.0" -Body ($toxic | ConvertTo-Json -Depth 4) -UseBasicParsing | Out-Null
}

function Clear-Toxics([string]$proxy) {
    try {
        $list = (Invoke-WebRequest -Uri "$toxiApi/proxies/$proxy/toxics" -UserAgent "tokengate-cli/1.0" -UseBasicParsing).Content | ConvertFrom-Json
        foreach ($t in $list) {
            Invoke-WebRequest -Uri "$toxiApi/proxies/$proxy/toxics/$($t.name)" -Method Delete -UserAgent "tokengate-cli/1.0" -UseBasicParsing | Out-Null
        }
    } catch {}
}

function Send-Completion([string]$key, [string]$prompt, [bool]$stream = $false, [int]$maxTokens = 20, [int]$timeoutSec = 25, [int]$tokenIntervalMs = 5) {
    $body = @{
        model = "gpt-4o-mini-mock"
        messages = @(@{ role = "user"; content = $prompt })
        max_tokens = $maxTokens
        temperature = 0.7
        stream = $stream
        mock_options = @{ delay_ms = 10; token_interval_ms = $tokenIntervalMs }
    } | ConvertTo-Json -Depth 4
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    try {
        $resp = Invoke-WebRequest -Uri "http://localhost:8080/v1/chat/completions" -Method Post -ContentType "application/json" `
            -Headers @{ Authorization = "Bearer $key"; Accept = "text/event-stream, application/json" } -Body $body -TimeoutSec $timeoutSec -UseBasicParsing
        $sw.Stop()
        return [PSCustomObject]@{ status = $resp.StatusCode; node = $resp.Headers["X-Upstream-Node"]; body = $resp.Content; ms = $sw.ElapsedMilliseconds }
    } catch [System.Net.WebException] {
        $sw.Stop()
        $code = if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode } else { 0 }
        return [PSCustomObject]@{ status = $code; node = ""; body = $_.Exception.Message; ms = $sw.ElapsedMilliseconds }
    } catch {
        $sw.Stop()
        return [PSCustomObject]@{ status = 0; node = ""; body = $_.Exception.Message; ms = $sw.ElapsedMilliseconds }
    }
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

function Wait-KafkaLagZero([int]$timeoutSec = 60) {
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

function Stop-Proc($p) { if ($p -and !$p.HasExited) { try { taskkill /PID $p.Id /T /F | Out-Null } catch {} } }

Write-Host "=== Setting up Toxiproxy & resetting DB/Redis ==="
Setup-Proxies
docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -e "TRUNCATE TABLE usage_logs; TRUNCATE TABLE failed_events; UPDATE api_keys SET credit_balance_micros = 10000000000 WHERE key_prefix LIKE 'tg_bench_hot_%'; UPDATE api_keys SET credit_balance_micros = 1000000000 WHERE key_prefix LIKE 'tg_bench_user_%';"
docker exec tokengate-redis redis-cli FLUSHDB | Out-Null

$mock1 = $null; $mock2 = $null; $gw = $null; $bw = $null
try {
    $mock1 = Start-Process -FilePath $javaExe -ArgumentList "-Xms256m","-Xmx256m","-jar",$mockJar,"--server.port=8090" -NoNewWindow -PassThru
    $mock2 = Start-Process -FilePath $javaExe -ArgumentList "-Xms256m","-Xmx256m","-jar",$mockJar,"--server.port=8091" -NoNewWindow -PassThru
    $bw    = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk","--spring.datasource.url=jdbc:mysql://localhost:13306/tokengate?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC&rewriteBatchedStatements=true&useServerPrepStmts=false" -NoNewWindow -PassThru
    $gw    = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-XX:+UseG1GC","-jar",$gwJar,"--spring.profiles.active=phase5,thread-virtual","--tokengate.upstream.primary-url=http://localhost:18090","--tokengate.upstream.backup-url=http://localhost:8091","--spring.data.redis.port=16379","--tokengate.cb.wait-open-seconds=4","--tokengate.cb.sliding-window-size=10","--tokengate.cb.min-calls=6" -NoNewWindow -PassThru

    Wait-Health "http://localhost:8090/actuator/health"
    Wait-Health "http://localhost:8091/actuator/health"
    Wait-Health "http://localhost:8081/actuator/health"
    Wait-Health "http://localhost:8080/actuator/health"

    # Warmup prime
    Send-Completion "tg_bench_user_0001" "warmup" | Out-Null

    # --- TC-071: mock_primary TCP Blackhole -> timeout isolation + CB OPEN + backup fallback ---
    try {
        Add-Toxic "mock_primary" @{ name = "bh"; type = "timeout"; stream = "downstream"; attributes = @{ timeout = 0 } }
        # Fire 6 parallel blackhole requests so min-calls=6 trips CB in ~15s (not 90s sequentially!)
        $jobs = 1..6 | ForEach-Object {
            Start-Job -ScriptBlock {
                param($idx)
                $b = '{"model":"gpt-4o-mini-mock","messages":[{"role":"user","content":"bh"}],"max_tokens":16,"stream":false}'
                try {
                    $r = Invoke-WebRequest -Uri "http://localhost:8080/v1/chat/completions" -Method Post -ContentType "application/json" -Headers @{ Authorization = "Bearer tg_bench_user_0071" } -Body $b -TimeoutSec 25 -UseBasicParsing
                    return "$($r.StatusCode):$($r.Headers['X-Upstream-Node'])"
                } catch { return "ERR" }
            } -ArgumentList $_
        }
        $jobOuts = $jobs | Wait-Job | Receive-Job; $jobs | Remove-Job
        $cbState = Get-PromMetric '^tokengate_circuitbreaker_state\{.*\}\s+([0-9.eE+-]+)'
        $fastFallback = Send-Completion "tg_bench_user_0071" "after-bh"
        Clear-Toxics "mock_primary"
        Start-Sleep -Seconds 5
        1..5 | ForEach-Object { Send-Completion "tg_bench_user_0071" "recover-$_" | Out-Null }
        if ($cbState -eq 1.0 -and $fastFallback.status -eq 200 -and $fastFallback.node -eq "backup" -and $fastFallback.ms -lt 1000) {
            Record-TC "TC-071" "PASS" "CB=OPEN, fallback=backup in $($fastFallback.ms)ms, parallel=$($jobOuts -join ',')"
        } else {
            Record-TC "TC-071" "FAIL" "cbState=$cbState fallback=$($fastFallback.status)/$($fastFallback.node)/$($fastFallback.ms)ms" "Expected CB OPEN + fast backup"
        }
    } catch { Clear-Toxics "mock_primary"; Record-TC "TC-071" "FAIL" "" $_.Exception.Message }

    # --- TC-072: mock_primary latency=3600ms + jitter=400ms -> Slow Call CB OPEN + fast backup ---
    try {
        Add-Toxic "mock_primary" @{ name = "slow"; type = "latency"; stream = "downstream"; attributes = @{ latency = 3600; jitter = 400 } }
        $jobs = 1..6 | ForEach-Object {
            Start-Job -ScriptBlock {
                $b = '{"model":"gpt-4o-mini-mock","messages":[{"role":"user","content":"slow"}],"max_tokens":16,"stream":false}'
                $r = Invoke-WebRequest -Uri "http://localhost:8080/v1/chat/completions" -Method Post -ContentType "application/json" -Headers @{ Authorization = "Bearer tg_bench_user_0072" } -Body $b -TimeoutSec 20 -UseBasicParsing
                return "$($r.StatusCode):$($r.Headers['X-Upstream-Node'])"
            }
        }
        $jobs | Wait-Job | Out-Null; $jobs | Remove-Job
        $cbState = Get-PromMetric '^tokengate_circuitbreaker_state\{.*\}\s+([0-9.eE+-]+)'
        $fast = Send-Completion "tg_bench_user_0072" "fast-after-slow"
        Clear-Toxics "mock_primary"
        Start-Sleep -Seconds 5
        1..5 | ForEach-Object { Send-Completion "tg_bench_user_0072" "recover-$_" | Out-Null }
        if ($cbState -eq 1.0 -and $fast.status -eq 200 -and $fast.node -eq "backup" -and $fast.ms -lt 500) {
            Record-TC "TC-072" "PASS" "SlowCall CB=OPEN, backup=$($fast.ms)ms"
        } else {
            Record-TC "TC-072" "FAIL" "cb=$cbState fast=$($fast.status)/$($fast.node)/$($fast.ms)ms" "Slow Call CB did not open or fallback slow"
        }
    } catch { Clear-Toxics "mock_primary"; Record-TC "TC-072" "FAIL" "" $_.Exception.Message }

    # --- TC-073: mock_primary bandwidth=1KB/s under 10 concurrent SSE streams ---
    try {
        Add-Toxic "mock_primary" @{ name = "bw1k"; type = "bandwidth"; stream = "downstream"; attributes = @{ rate = 1 } }
        $jobs = 1..10 | ForEach-Object {
            Start-Job -ScriptBlock {
                $b = '{"model":"gpt-4o-mini-mock","messages":[{"role":"user","content":"bw"}],"max_tokens":10,"stream":true,"mock_options":{"delay_ms":10,"token_interval_ms":5}}'
                try {
                    $r = Invoke-WebRequest -Uri "http://localhost:8080/v1/chat/completions" -Method Post -ContentType "application/json" -Headers @{ Authorization = "Bearer tg_bench_user_0073"; Accept = "text/event-stream, application/json" } -Body $b -TimeoutSec 25 -UseBasicParsing
                    return $r.StatusCode
                } catch { return 0 }
            }
        }
        $outs = $jobs | Wait-Job | Receive-Job; $jobs | Remove-Job
        Clear-Toxics "mock_primary"
        Start-Sleep -Seconds 2
        $activeAfter = [int](Get-PromMetric '^tokengate_sse_active_connections\{.*\}\s+([0-9.eE+-]+)')
        $okCnt = ($outs | Where-Object { $_ -eq 200 }).Count
        if ($okCnt -ge 8 -and $activeAfter -eq 0) {
            Record-TC "TC-073" "PASS" "1KB/s SSE ok=$okCnt/10, active_after=$activeAfter"
        } else {
            Record-TC "TC-073" "FAIL" "ok=$okCnt/10 active_after=$activeAfter" "Bandwidth-limited SSE failed or leaked"
        }
    } catch { Clear-Toxics "mock_primary"; Record-TC "TC-073" "FAIL" "" $_.Exception.Message }

    # --- TC-074: mock_primary reset_peer -> JSON fallback to backup & SSE resilience ---
    try {
        Add-Toxic "mock_primary" @{ name = "rst"; type = "reset_peer"; stream = "downstream"; attributes = @{ timeout = 0 } }
        $rJson = Send-Completion "tg_bench_user_0074" "reset-json" $false
        $rSse  = Send-Completion "tg_bench_user_0074" "reset-sse" $true 6
        Clear-Toxics "mock_primary"
        Start-Sleep -Seconds 5
        1..5 | ForEach-Object { Send-Completion "tg_bench_user_0074" "recover-$_" | Out-Null }
        if ($rJson.status -eq 200 -and $rJson.node -eq "backup" -and $rSse.status -eq 200) {
            Record-TC "TC-074" "PASS" "reset_peer JSON=200(backup), SSE=200($($rSse.node))"
        } else {
            Record-TC "TC-074" "FAIL" "JSON=$($rJson.status)/$($rJson.node) SSE=$($rSse.status)/$($rSse.node)" "reset_peer not handled cleanly"
        }
    } catch { Clear-Toxics "mock_primary"; Record-TC "TC-074" "FAIL" "" $_.Exception.Message }

    # --- TC-075: redis_proxy latency=800ms (> 500ms timeout) -> Fail-Closed 503, 0 unhandled 500s, recovers < 5s ---
    try {
        Add-Toxic "redis_proxy" @{ name = "rlat"; type = "latency"; stream = "downstream"; attributes = @{ latency = 800; jitter = 0 } }
        $c503 = 0; $c500 = 0
        for ($i = 0; $i -lt 10; $i++) {
            $r = Send-Completion "tg_bench_user_0075" "redis-lat-$i"
            if ($r.status -eq 503) { $c503++ } elseif ($r.status -eq 500) { $c500++ }
        }
        Clear-Toxics "redis_proxy"
        Start-Sleep -Seconds 2
        $rec = Send-Completion "tg_bench_user_0075" "redis-lat-rec"
        if ($c503 -ge 8 -and $c500 -eq 0 -and $rec.status -eq 200) {
            Record-TC "TC-075" "PASS" "503=$c503/10, 500=$c500, recovered=200"
        } else {
            Record-TC "TC-075" "FAIL" "503=$c503/10 500=$c500 rec=$($rec.status)" "Expected Fail-Closed 503 and 0 unhandled 500s"
        }
    } catch { Clear-Toxics "redis_proxy"; Record-TC "TC-075" "FAIL" "" $_.Exception.Message }

    # --- TC-076: redis_proxy TCP Blackhole -> Fail-Closed 503, 0 unhandled 500s, recovers ---
    try {
        Add-Toxic "redis_proxy" @{ name = "rbh"; type = "timeout"; stream = "downstream"; attributes = @{ timeout = 0 } }
        $c503 = 0; $c500 = 0
        for ($i = 0; $i -lt 5; $i++) {
            $r = Send-Completion "tg_bench_user_0076" "redis-bh-$i"
            if ($r.status -eq 503) { $c503++ } elseif ($r.status -eq 500) { $c500++ }
        }
        Clear-Toxics "redis_proxy"
        Start-Sleep -Seconds 2
        $rec = Send-Completion "tg_bench_user_0076" "redis-bh-rec"
        if ($c503 -eq 5 -and $c500 -eq 0 -and $rec.status -eq 200) {
            Record-TC "TC-076" "PASS" "503=$c503/5, 500=$c500, recovered=200"
        } else {
            Record-TC "TC-076" "FAIL" "503=$c503/5 500=$c500 rec=$($rec.status)" "Expected 503 under Redis blackhole"
        }
    } catch { Clear-Toxics "redis_proxy"; Record-TC "TC-076" "FAIL" "" $_.Exception.Message }

    # --- TC-077: redis_proxy TCP Reset Flapping (5 cycles) -> Lettuce auto-reconnect ---
    try {
        for ($c = 0; $c -lt 5; $c++) {
            Add-Toxic "redis_proxy" @{ name = "rrst"; type = "reset_peer"; stream = "downstream"; attributes = @{ timeout = 0 } }
            Send-Completion "tg_bench_user_0077" "flap-$c" | Out-Null
            Clear-Toxics "redis_proxy"
            Start-Sleep -Milliseconds 500
        }
        Start-Sleep -Seconds 2
        $okAfter = 0
        for ($i = 0; $i -lt 10; $i++) {
            if ((Send-Completion "tg_bench_user_0077" "after-flap-$i").status -eq 200) { $okAfter++ }
        }
        if ($okAfter -eq 10) {
            Record-TC "TC-077" "PASS" "5 reset cycles -> post-flap 200=$okAfter/10"
        } else {
            Record-TC "TC-077" "FAIL" "post-flap 200=$okAfter/10" "Lettuce did not cleanly recover from flapping"
        }
    } catch { Clear-Toxics "redis_proxy"; Record-TC "TC-077" "FAIL" "" $_.Exception.Message }

    # --- TC-078: billing-worker -> MySQL 2000ms latency -> gateway P95 unaffected (< 150ms), Lag drains to 0 ---
    try {
        Wait-KafkaLagZero | Out-Null
        Add-Toxic "mysql_proxy" @{ name = "mlat"; type = "latency"; stream = "downstream"; attributes = @{ latency = 2000 } }
        $latencies = @(); $okCnt = 0
        for ($i = 0; $i -lt 40; $i++) {
            $r = Send-Completion "tg_bench_user_0078" "mysql-slow-$i"
            if ($r.status -eq 200) { $okCnt++; $latencies += $r.ms }
        }
        $sorted = $latencies | Sort-Object
        $p95 = $sorted[[int]([math]::Floor($sorted.Count * 0.95))]
        Clear-Toxics "mysql_proxy"
        $drainSec = Wait-KafkaLagZero 60
        if ($okCnt -eq 40 -and $p95 -lt 150 -and $drainSec -ge 0) {
            Record-TC "TC-078" "PASS" "MySQL +2000ms: gateway ok=$okCnt/40 P95=${p95}ms (<150ms), Lag drained in ${drainSec}s"
        } else {
            Record-TC "TC-078" "FAIL" "ok=$okCnt/40 P95=${p95}ms drain=${drainSec}s" "Gateway affected by MySQL latency or Lag stuck"
        }
    } catch { Clear-Toxics "mysql_proxy"; Record-TC "TC-078" "FAIL" "" $_.Exception.Message }

    # --- TC-079: billing-worker -> MySQL 10s TCP Blackhole -> gateway 100% 200, 0 events lost ---
    try {
        Wait-KafkaLagZero | Out-Null
        $beforeDb = [long](docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -N -e "SELECT COUNT(*) FROM usage_logs;" 2>$null).Trim()
        Add-Toxic "mysql_proxy" @{ name = "mbh"; type = "timeout"; stream = "downstream"; attributes = @{ timeout = 0 } }
        $okCnt = 0
        $sw = [System.Diagnostics.Stopwatch]::StartNew()
        while ($sw.Elapsed.TotalSeconds -lt 10) {
            if ((Send-Completion "tg_bench_user_0079" "mysql-bh-$okCnt").status -eq 200) { $okCnt++ }
        }
        Clear-Toxics "mysql_proxy"
        $drainSec = Wait-KafkaLagZero 60
        Start-Sleep -Seconds 2
        $afterDb = [long](docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -N -e "SELECT COUNT(*) FROM usage_logs;" 2>$null).Trim()
        $delta = $afterDb - $beforeDb
        if ($okCnt -gt 0 -and $delta -eq $okCnt -and $drainSec -ge 0) {
            Record-TC "TC-079" "PASS" "10s MySQL blackhole: gateway 200=$okCnt, DB delta=$delta (0 lost), drain=${drainSec}s"
        } else {
            Record-TC "TC-079" "FAIL" "gateway 200=$okCnt DB delta=$delta drain=${drainSec}s" "Event loss or worker failed to recover"
        }
    } catch { Clear-Toxics "mysql_proxy"; Record-TC "TC-079" "FAIL" "" $_.Exception.Message }

    # --- TC-080: mock_primary slicer (10B packets, 5ms delay) under SSE streaming ---
    try {
        Add-Toxic "mock_primary" @{ name = "slice"; type = "slicer"; stream = "downstream"; attributes = @{ average_size = 10; size_variation = 5; delay = 5000 } }
        $r = Send-Completion "tg_bench_user_0080" "slicer-sse" $true 8 30 5
        Clear-Toxics "mock_primary"
        if ($r.status -eq 200 -and $r.body -and $r.body.Contains("data: [DONE]") -and $r.body.Contains("concurrency ") -and $r.body.Contains('"completion_tokens":8')) {
            Record-TC "TC-080" "PASS" "10B packet slicer SSE parsed 100% cleanly ([DONE] received)"
        } else {
            Record-TC "TC-080" "FAIL" "status=$($r.status) len=$($r.body.Length)" "Fragmented SSE chunk parsing failed"
        }
    } catch { Clear-Toxics "mock_primary"; Record-TC "TC-080" "FAIL" "" $_.Exception.Message }

} finally {
    foreach ($p in @("mock_primary", "redis_proxy", "mysql_proxy")) { Clear-Toxics $p }
    Stop-Proc $gw
    Stop-Proc $bw
    Stop-Proc $mock1
    Stop-Proc $mock2
}

$outDir = Split-Path -Parent $OutputJsonPath
New-Item -ItemType Directory -Force -Path $outDir | Out-Null
$results | ConvertTo-Json -Depth 4 | Set-Content -Path $OutputJsonPath -Encoding UTF8
$pass = ($results | Where-Object { $_.status -eq "PASS" }).Count
Write-Host "=== SUITE A COMPLETE: $pass / $($results.Count) PASS -> $OutputJsonPath ==="
