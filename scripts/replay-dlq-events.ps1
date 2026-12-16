<#
.SYNOPSIS
    TC-097: Replays PENDING rows from MySQL failed_events back into Kafka (llm.usage.events),
    optionally overriding api_key_id after operational remediation, and marks them REPLAYED.
#>
param(
    [long]$OverrideApiKeyId = 0
)

$ErrorActionPreference = "Stop"

$prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
$rows = docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -N -e "SELECT id, payload FROM failed_events WHERE status = 'PENDING' ORDER BY id ASC;" 2>$null
$ErrorActionPreference = $prev

$replayedIds = @()
$keyedLines = New-Object System.Collections.Generic.List[string]

foreach ($row in $rows) {
    if ([string]::IsNullOrWhiteSpace($row)) { continue }
    $idx = $row.IndexOf("`t")
    if ($idx -lt 1) { continue }
    $id = [long]$row.Substring(0, $idx)
    $payloadStr = $row.Substring($idx + 1)

    $obj = $payloadStr | ConvertFrom-Json
    if ($OverrideApiKeyId -gt 0) {
        $obj.api_key_id = $OverrideApiKeyId
        $payloadStr = $obj | ConvertTo-Json -Compress
    }
    $key = if ($null -ne $obj.api_key_id) { [string]$obj.api_key_id } else { "0" }
    $keyedLines.Add("$key|$payloadStr")
    $replayedIds += $id
}

if ($replayedIds.Count -eq 0) {
    Write-Host '{"replayed":0,"status":"NONE_PENDING"}'
    exit 0
}

$prev = $ErrorActionPreference; $ErrorActionPreference = "Continue"
$keyedLines | docker exec -i tokengate-kafka /opt/kafka/bin/kafka-console-producer.sh `
    --bootstrap-server localhost:9092 `
    --topic llm.usage.events `
    --property "parse.key=true" `
    --property "key.separator=|" 2>$null | Out-Null
$exitCode = $LASTEXITCODE
$ErrorActionPreference = $prev

if ($exitCode -ne 0) {
    throw "Failed to replay DLQ events into Kafka"
}

$idList = ($replayedIds -join ",")
docker exec -e MYSQL_PWD=tokengate tokengate-mysql mysql -utokengate tokengate -e "UPDATE failed_events SET status = 'REPLAYED', resolved_at = NOW(3) WHERE id IN ($idList);" 2>$null

Write-Host (([PSCustomObject]@{ replayed = $replayedIds.Count; ids = $replayedIds; status = "REPLAYED" }) | ConvertTo-Json -Compress)
