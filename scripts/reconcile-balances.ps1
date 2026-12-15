<#
.SYNOPSIS
    T3-7: Audits all 1,002 API key accounts for exact 0-micros balance reconciliation
    across MySQL (initial seed - SUM(usage_logs.cost_micros) == api_keys.credit_balance_micros)
    and Redis (tg:apikey:credit:{id} == api_keys.credit_balance_micros).
#>
param(
    [string]$Label = "audit"
)

$ErrorActionPreference = "Stop"

$sql = @"
SELECT
    a.id,
    a.key_prefix,
    CASE
        WHEN a.key_prefix LIKE 'tg_bench_hot_%' THEN 10000000000
        WHEN a.key_prefix = 'tg_bench_zero_credit' THEN 0
        ELSE 1000000000
    END AS initial_micros,
    COALESCE(u.total_cost, 0) AS ledger_cost_micros,
    a.credit_balance_micros AS db_credit_micros,
    (CASE
        WHEN a.key_prefix LIKE 'tg_bench_hot_%' THEN 10000000000
        WHEN a.key_prefix = 'tg_bench_zero_credit' THEN 0
        ELSE 1000000000
    END - COALESCE(u.total_cost, 0) - a.credit_balance_micros) AS db_drift_micros
FROM api_keys a
LEFT JOIN (
    SELECT api_key_id, SUM(cost_micros) AS total_cost
    FROM usage_logs
    WHERE status IN ('COMPLETED', 'CANCELLED', 'CACHE_HIT')
    GROUP BY api_key_id
) u ON a.id = u.api_key_id
ORDER BY a.id ASC;
"@

$prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
$rows = docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -N -e $sql 2>$null
$ErrorActionPreference = $prev

$totalAccounts = 0
$dbMismatchCount = 0
$dbTotalAbsDrift = 0L
$dbBalanceMap = @{}

foreach ($line in $rows) {
    if ([string]::IsNullOrWhiteSpace($line)) { continue }
    $parts = $line -split "`t"
    if ($parts.Length -lt 6) { continue }
    $totalAccounts++
    $id = [long]$parts[0]
    $prefix = $parts[1]
    $dbCredit = [long]$parts[4]
    $dbDrift = [long]$parts[5]
    $dbBalanceMap[$id] = $dbCredit
    if ($dbDrift -ne 0L) {
        $dbMismatchCount++
        $dbTotalAbsDrift += [math]::Abs($dbDrift)
        Write-Host "[DB DRIFT] id=$id prefix=$prefix drift=$dbDrift micros"
    }
}

# Check Redis live balance parity for every hydrated tg:apikey:credit:* key
$prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
$redisKeys = docker exec tokengate-redis redis-cli --scan --pattern "tg:apikey:credit:*" 2>$null
$ErrorActionPreference = $prev

$redisChecked = 0
$redisMismatchCount = 0
$redisTotalAbsDrift = 0L

foreach ($rk in $redisKeys) {
    if ([string]::IsNullOrWhiteSpace($rk)) { continue }
    if ($rk -match '^tg:apikey:credit:(\d+)$') {
        $id = [long]$Matches[1]
        $prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
        $valStr = (docker exec tokengate-redis redis-cli GET $rk 2>$null).Trim()
        $ErrorActionPreference = $prev
        if ($valStr -match '^-?\d+$') {
            $redisChecked++
            $redisBal = [long]$valStr
            $dbBal = $dbBalanceMap[$id]
            $diff = $redisBal - $dbBal
            if ($diff -ne 0L) {
                $redisMismatchCount++
                $redisTotalAbsDrift += [math]::Abs($diff)
                Write-Host "[REDIS DRIFT] id=$id redis=$redisBal db=$dbBal diff=$diff micros"
            }
        }
    }
}

$summary = [PSCustomObject]@{
    label = $Label
    total_accounts_checked = $totalAccounts
    mysql_ledger_mismatches = $dbMismatchCount
    mysql_total_abs_drift_micros = $dbTotalAbsDrift
    redis_hydrated_keys_checked = $redisChecked
    redis_mysql_mismatches = $redisMismatchCount
    redis_total_abs_drift_micros = $redisTotalAbsDrift
    status = if ($totalAccounts -eq 1002 -and $dbMismatchCount -eq 0 -and $redisMismatchCount -eq 0) { "PASS" } else { "FAIL" }
}

Write-Host ($summary | ConvertTo-Json -Compress)

if ($summary.status -ne "PASS") {
    exit 1
}
