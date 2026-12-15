<#
.SYNOPSIS
    T3-7: Live Phase 2 -> Phase 3 cutover & Phase 3 -> Phase 2 rollback verification
    with 1,002-account balance reconciliation (0 micros drift) after every transition.
#>
$ErrorActionPreference = "Stop"

$javaExe = "C:\Users\user\.gradle\jdks\eclipse_adoptium-25-amd64-windows.2\bin\java.exe"
$root = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$mockJar = Join-Path $root "mock-llm\build\libs\mock-llm-0.1.0-SNAPSHOT.jar"
$gwJar = Join-Path $root "gateway-api\build\libs\gateway-api-0.1.0-SNAPSHOT.jar"
$bwJar = Join-Path $root "billing-worker\build\libs\billing-worker-0.1.0-SNAPSHOT.jar"
$reconcileScript = Join-Path $PSScriptRoot "reconcile-balances.ps1"

function Wait-Health([string]$url, [int]$timeoutSec = 30) {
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

function Wait-KafkaLagZero([int]$timeoutSec = 60) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    while ($sw.Elapsed.TotalSeconds -lt $timeoutSec) {
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        $raw = docker exec tokengate-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group tokengate-billing-worker 2>$null
        $ErrorActionPreference = $prev
        $lag = 0L; $seen = $false
        foreach ($line in $raw) {
            if ($line -match 'llm\.usage\.events\s+\d+\s+\d+\s+\d+\s+(\d+)') {
                $seen = $true
                $lag += [long]$Matches[1]
            }
        }
        if ($seen -and $lag -eq 0L) {
            Start-Sleep -Seconds 1
            return
        }
        Start-Sleep -Milliseconds 500
    }
    throw "Kafka lag did not drain to 0 within ${timeoutSec}s"
}

function Send-MixedTraffic([int]$count, [int]$idemRetries = 0) {
    $ok = 0; $replayed = 0
    for ($i = 1; $i -le $count; $i++) {
        $key = if ($i % 5 -eq 0) { "tg_bench_hot_01" } else { "tg_bench_user_{0:D4}" -f (($i % 50) + 1) }
        $temp = if ($i % 4 -eq 0) { 0.0 } else { 0.7 }
        $content = if ($temp -eq 0.0) { "Cutover cacheable prompt #" + ($i % 10) } else { "Cutover unique prompt $i $([guid]::NewGuid())" }
        $body = @{
            model = "gpt-4o-mini-mock"
            messages = @(@{ role = "user"; content = $content })
            max_tokens = 64
            temperature = $temp
            stream = $false
            mock_options = @{ delay_ms = 5 }
        } | ConvertTo-Json -Depth 4

        $headers = @{ Authorization = "Bearer $key" }
        $idemKey = $null
        if ($idemRetries -gt 0 -and $i -le $idemRetries) {
            $idemKey = "cutover-idem-$i"
            $headers["Idempotency-Key"] = $idemKey
        }

        $resp = Invoke-WebRequest -Uri "http://localhost:8080/v1/chat/completions" -Method Post -ContentType "application/json" -Headers $headers -Body $body -UseBasicParsing
        if ($resp.StatusCode -eq 200) { $ok++ }

        if ($idemKey) {
            $retryResp = Invoke-WebRequest -Uri "http://localhost:8080/v1/chat/completions" -Method Post -ContentType "application/json" -Headers $headers -Body $body -UseBasicParsing
            if ($retryResp.StatusCode -eq 200 -and $retryResp.Headers["X-Idempotency-Replayed"] -eq "true") {
                $replayed++
            } else {
                throw "Expected X-Idempotency-Replayed=true for $idemKey"
            }
        }
    }
    Write-Host "Sent count=$count ok=$ok idem_replayed=$replayed"
}

function Stop-ProcessGracefully($proc) {
    if ($proc -and !$proc.HasExited) {
        try {
            $proc.CloseMainWindow() | Out-Null
            if (!$proc.WaitForExit(3000)) { $proc.Kill() }
        } catch {
            try { $proc.Kill() } catch {}
        }
        $proc.WaitForExit()
    }
}

Write-Host "=== Resetting MySQL & Redis to clean 1,002-account seed ==="
docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -e "TRUNCATE TABLE usage_logs; TRUNCATE TABLE failed_events; UPDATE api_keys SET credit_balance_micros = 10000000000 WHERE key_prefix LIKE 'tg_bench_hot_%'; UPDATE api_keys SET credit_balance_micros = 1000000000 WHERE key_prefix LIKE 'tg_bench_user_%'; UPDATE api_keys SET credit_balance_micros = 1000000000 WHERE key_prefix = 'tg_bench_low_quota'; UPDATE api_keys SET credit_balance_micros = 0 WHERE key_prefix = 'tg_bench_zero_credit';"
docker exec tokengate-redis redis-cli FLUSHDB | Out-Null

$mockProc = $null; $gwProc = $null; $bwProc = $null
try {
    $mockProc = Start-Process -FilePath $javaExe -ArgumentList "-Xms256m","-Xmx256m","-jar",$mockJar -NoNewWindow -PassThru
    Wait-Health "http://localhost:8090/actuator/health"

    Write-Host "=== Stage A: Phase 2 Traffic (300 reqs) ==="
    $gwProc = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase2" -NoNewWindow -PassThru
    Wait-Health "http://localhost:8080/actuator/health"
    Send-MixedTraffic -count 300
    # Wait for 10s Write-Back scheduler tick to flush all deltas cleanly before shutdown
    Start-Sleep -Seconds 12
    Stop-ProcessGracefully $gwProc; $gwProc = $null
    & $reconcileScript -Label "stage-A-phase2"

    Write-Host "=== Stage B: Cutover to Phase 3 (300 reqs + 20 Idempotency-Key replays) ==="
    $bwProc = Start-Process -FilePath $javaExe -ArgumentList "-Xms384m","-Xmx384m","-jar",$bwJar,"--spring.profiles.active=jdbc-bulk" -NoNewWindow -PassThru
    $gwProc = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase3" -NoNewWindow -PassThru
    Wait-Health "http://localhost:8081/actuator/health"
    Wait-Health "http://localhost:8080/actuator/health"
    Send-MixedTraffic -count 300 -idemRetries 20
    Wait-KafkaLagZero
    & $reconcileScript -Label "stage-B-cutover-phase3"

    Write-Host "=== Stage C: Rollback to Phase 2 (200 reqs) ==="
    Stop-ProcessGracefully $gwProc; $gwProc = $null
    Wait-KafkaLagZero
    Stop-ProcessGracefully $bwProc; $bwProc = $null

    $gwProc = Start-Process -FilePath $javaExe -ArgumentList "-Xms512m","-Xmx512m","-jar",$gwJar,"--spring.profiles.active=phase2" -NoNewWindow -PassThru
    Wait-Health "http://localhost:8080/actuator/health"
    Send-MixedTraffic -count 200
    Start-Sleep -Seconds 12
    Stop-ProcessGracefully $gwProc; $gwProc = $null
    & $reconcileScript -Label "stage-C-rollback-phase2"

    $totalLogs = (docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -N -e "SELECT COUNT(*) FROM usage_logs;" 2>$null).Trim()
    Write-Host "=== FINAL VERIFICATION: usage_logs=$totalLogs (expected 800; 20 Idempotency-Key replays excluded) ==="
    if ([int]$totalLogs -ne 800) {
        throw "Expected 800 usage_logs rows, got $totalLogs"
    }
} finally {
    Stop-ProcessGracefully $gwProc
    Stop-ProcessGracefully $bwProc
    Stop-ProcessGracefully $mockProc
}
