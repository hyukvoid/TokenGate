<#
.SYNOPSIS
    Runs k6 warmup, steady, and spike benchmarks while sampling HikariCP, JVM Heap/GC, and MySQL InnoDB Row Lock metrics.
#>
param(
    [Parameter(Mandatory = $true)]
    [string]$PhaseName,
    [string]$GatewayUrl = "http://localhost:8080",
    [string]$BillingUrl = "http://localhost:8081",
    [string]$K6TargetUrl = "http://host.docker.internal:8080",
    [switch]$SampleKafkaLag
)

$ErrorActionPreference = "Stop"
$resultsDir = Join-Path $PSScriptRoot "..\results"
New-Item -ItemType Directory -Force -Path $resultsDir | Out-Null

function Get-KafkaConsumerLag {
    $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    $raw = docker exec tokengate-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group tokengate-billing-worker 2>$null
    $ErrorActionPreference = $prev
    $totalLag = 0L
    foreach ($line in $raw) {
        if ($line -match 'llm\.usage\.events\s+\d+\s+\d+\s+\d+\s+(\d+)') {
            $totalLag += [long]$Matches[1]
        }
    }
    return $totalLag
}

function Get-BillingHikari {
    try {
        $metrics = (Invoke-WebRequest -Uri "$BillingUrl/actuator/prometheus" -UseBasicParsing -TimeoutSec 3).Content
        $active = 0.0; $pending = 0.0
        foreach ($line in ($metrics -split "`n")) {
            if ($line -match '^hikaricp_connections_active\{.*\}\s+([0-9.eE+-]+)') { $active = [double]$Matches[1] }
            elseif ($line -match '^hikaricp_connections_pending\{.*\}\s+([0-9.eE+-]+)') { $pending = [double]$Matches[1] }
        }
        return [PSCustomObject]@{ active = $active; pending = $pending }
    } catch {
        return [PSCustomObject]@{ active = 0.0; pending = 0.0 }
    }
}

function Get-MySqlLocks {
    $prev = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    $raw = docker exec -e MYSQL_PWD=root tokengate-mysql mysql -uroot -N -e "SHOW GLOBAL STATUS WHERE Variable_name IN ('Innodb_row_lock_waits','Innodb_row_lock_time','Innodb_row_lock_time_avg','Innodb_row_lock_time_max');" 2>$null
    $ErrorActionPreference = $prev
    $map = @{}
    foreach ($line in $raw) {
        $parts = $line -split "`t"
        if ($parts.Length -eq 2) { $map[$parts[0]] = [long]$parts[1] }
    }
    return $map
}

function Sample-GatewayMetrics {
    $metrics = (Invoke-WebRequest -Uri "$GatewayUrl/actuator/prometheus" -UseBasicParsing -TimeoutSec 5).Content
    $active = 0.0; $pending = 0.0; $heapUsed = 0.0; $heapMax = 0.0; $gcMax = 0.0; $gcCount = 0.0; $gcSum = 0.0
    foreach ($line in ($metrics -split "`n")) {
        if ($line -match '^hikaricp_connections_active\{.*\}\s+([0-9.eE+-]+)') { $active = [double]$Matches[1] }
        elseif ($line -match '^hikaricp_connections_pending\{.*\}\s+([0-9.eE+-]+)') { $pending = [double]$Matches[1] }
        elseif ($line -match '^jvm_memory_used_bytes\{.*area="heap".*\}\s+([0-9.eE+-]+)') { $heapUsed += [double]$Matches[1] }
        elseif ($line -match '^jvm_memory_max_bytes\{.*area="heap".*\}\s+([0-9.eE+-]+)') {
            $v = [double]$Matches[1]; if ($v -gt 0) { $heapMax += $v }
        }
        elseif ($line -match '^jvm_gc_pause_seconds_max\{.*\}\s+([0-9.eE+-]+)') {
            $v = [double]$Matches[1]; if ($v -gt $gcMax) { $gcMax = $v }
        }
        elseif ($line -match '^jvm_gc_pause_seconds_count\{.*\}\s+([0-9.eE+-]+)') { $gcCount += [double]$Matches[1] }
        elseif ($line -match '^jvm_gc_pause_seconds_sum\{.*\}\s+([0-9.eE+-]+)') { $gcSum += [double]$Matches[1] }
    }
    $mysqlCpu = (docker stats --no-stream --format "{{.CPUPerc}}" tokengate-mysql 2>$null).Trim().TrimEnd('%')
    $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
    $redisInfo = docker exec tokengate-redis redis-cli INFO stats memory 2>$null
    $ErrorActionPreference = $prev
    $redisOps = 0; $redisMemMb = 0.0; $redisEvicted = 0; $redisHits = 0; $redisMisses = 0
    foreach ($rl in $redisInfo) {
        if ($rl -match '^instantaneous_ops_per_sec:(\d+)') { $redisOps = [int]$Matches[1] }
        elseif ($rl -match '^used_memory:(\d+)') { $redisMemMb = [math]::Round(([double]$Matches[1]) / 1MB, 2) }
        elseif ($rl -match '^evicted_keys:(\d+)') { $redisEvicted = [long]$Matches[1] }
        elseif ($rl -match '^keyspace_hits:(\d+)') { $redisHits = [long]$Matches[1] }
        elseif ($rl -match '^keyspace_misses:(\d+)') { $redisMisses = [long]$Matches[1] }
    }
    return [PSCustomObject]@{
        hikari_active = $active
        hikari_pending = $pending
        heap_used_mb = [math]::Round($heapUsed / 1MB, 2)
        heap_max_mb = [math]::Round($heapMax / 1MB, 2)
        gc_pause_max_ms = [math]::Round($gcMax * 1000, 2)
        gc_pause_count = $gcCount
        gc_pause_sum_ms = [math]::Round($gcSum * 1000, 2)
        mysql_cpu_max_pct = if ($mysqlCpu) { [double]$mysqlCpu } else { 0.0 }
        mysql_cpu_pct = if ($mysqlCpu) { [double]$mysqlCpu } else { 0.0 }
        redis_ops_sec = $redisOps
        redis_mem_mb = $redisMemMb
        redis_evicted_keys = $redisEvicted
        redis_hits = $redisHits
        redis_misses = $redisMisses
    }
}

function Run-K6Scenario {
    param([string]$ScenarioName, [string]$ScriptFile)

    Write-Host "=== Running $PhaseName / $ScenarioName ($ScriptFile) ==="
    $locksBefore = Get-MySqlLocks
    $summaryPath = "/scripts/results/$PhaseName-$ScenarioName-summary.json"
    $loadTestHostDir = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path

    $proc = Start-Process -FilePath "docker" -ArgumentList @(
        "run", "--rm",
        "--add-host=host.docker.internal:host-gateway",
        "-e", "BASE_URL=$K6TargetUrl",
        "-v", "${loadTestHostDir}:/scripts",
        "grafana/k6:latest", "run",
        "--summary-export=$summaryPath",
        "/scripts/scripts/$ScriptFile"
    ) -NoNewWindow -PassThru -RedirectStandardOutput (Join-Path $resultsDir "$PhaseName-$ScenarioName-stdout.txt") -RedirectStandardError (Join-Path $resultsDir "$PhaseName-$ScenarioName-stderr.txt")

    $maxActive = 0.0; $maxPending = 0.0; $maxHeap = 0.0; $heapMax = 0.0; $maxGcMs = 0.0; $maxMysqlCpu = 0.0
    $maxRedisOps = 0; $maxRedisMem = 0.0; $maxRedisEvicted = 0
    $maxBillingActive = 0.0; $maxBillingPending = 0.0; $maxKafkaLag = 0L
    $samples = 0
    while (!$proc.HasExited) {
        Start-Sleep -Seconds 5
        try {
            $s = Sample-GatewayMetrics
            $samples++
            if ($s.hikari_active -gt $maxActive) { $maxActive = $s.hikari_active }
            if ($s.hikari_pending -gt $maxPending) { $maxPending = $s.hikari_pending }
            if ($s.heap_used_mb -gt $maxHeap) { $maxHeap = $s.heap_used_mb }
            if ($s.heap_max_mb -gt $heapMax) { $heapMax = $s.heap_max_mb }
            if ($s.gc_pause_max_ms -gt $maxGcMs) { $maxGcMs = $s.gc_pause_max_ms }
            if ($s.mysql_cpu_pct -gt $maxMysqlCpu) { $maxMysqlCpu = $s.mysql_cpu_pct }
            if ($s.redis_ops_sec -gt $maxRedisOps) { $maxRedisOps = $s.redis_ops_sec }
            if ($s.redis_mem_mb -gt $maxRedisMem) { $maxRedisMem = $s.redis_mem_mb }
            if ($s.redis_evicted_keys -gt $maxRedisEvicted) { $maxRedisEvicted = $s.redis_evicted_keys }
            if ($SampleKafkaLag) {
                $bh = Get-BillingHikari
                if ($bh.active -gt $maxBillingActive) { $maxBillingActive = $bh.active }
                if ($bh.pending -gt $maxBillingPending) { $maxBillingPending = $bh.pending }
                $lag = Get-KafkaConsumerLag
                if ($lag -gt $maxKafkaLag) { $maxKafkaLag = $lag }
            }
        } catch {}
    }

    $lagDrainSec = 0.0
    if ($SampleKafkaLag) {
        $drainSw = [System.Diagnostics.Stopwatch]::StartNew()
        while ($drainSw.Elapsed.TotalSeconds -lt 120) {
            $curLag = Get-KafkaConsumerLag
            if ($curLag -gt $maxKafkaLag) { $maxKafkaLag = $curLag }
            if ($curLag -eq 0) { break }
            Start-Sleep -Milliseconds 500
        }
        $drainSw.Stop()
        $lagDrainSec = [math]::Round($drainSw.Elapsed.TotalSeconds, 2)
    }

    $locksAfter = Get-MySqlLocks
    $deltaWaits = ($locksAfter['Innodb_row_lock_waits'] - $locksBefore['Innodb_row_lock_waits'])
    $deltaTimeMs = ($locksAfter['Innodb_row_lock_time'] - $locksBefore['Innodb_row_lock_time'])
    $avgLockMs = if ($deltaWaits -gt 0) { [math]::Round($deltaTimeMs / $deltaWaits, 2) } else { 0.0 }

    $finalSample = $null
    try { $finalSample = Sample-GatewayMetrics } catch {}

    $obs = [PSCustomObject]@{
        scenario = $ScenarioName
        samples = $samples
        hikari_active_max = $maxActive
        hikari_pending_max = $maxPending
        billing_hikari_active_max = $maxBillingActive
        billing_hikari_pending_max = $maxBillingPending
        heap_used_max_mb = $maxHeap
        heap_max_mb = $heapMax
        gc_pause_max_ms = $maxGcMs
        gc_pause_total_count = if ($finalSample) { $finalSample.gc_pause_count } else { 0 }
        gc_pause_total_ms = if ($finalSample) { $finalSample.gc_pause_sum_ms } else { 0 }
        mysql_cpu_max_pct = $maxMysqlCpu
        innodb_row_lock_waits_delta = $deltaWaits
        innodb_row_lock_time_ms_delta = $deltaTimeMs
        innodb_row_lock_avg_ms = $avgLockMs
        innodb_row_lock_time_max_ms = $locksAfter['Innodb_row_lock_time_max']
        redis_ops_sec_max = $maxRedisOps
        redis_mem_max_mb = $maxRedisMem
        redis_evicted_keys = $maxRedisEvicted
        kafka_lag_max = $maxKafkaLag
        kafka_lag_drain_sec = $lagDrainSec
    }

    $obs | ConvertTo-Json -Depth 4 | Set-Content (Join-Path $resultsDir "$PhaseName-$ScenarioName-obs.json")
    Write-Host ($obs | ConvertTo-Json -Compress)
}

Run-K6Scenario -ScenarioName "01-warmup" -ScriptFile "01-warmup.js"
Run-K6Scenario -ScenarioName "02-steady" -ScriptFile "02-steady.js"
Run-K6Scenario -ScenarioName "03-spike"  -ScriptFile "03-spike.js"
Write-Host "=== Completed all scenarios for $PhaseName ==="
