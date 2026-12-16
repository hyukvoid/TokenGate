<#
.SYNOPSIS
    TC-096: Replays Tier 3 local NDJSON fallback events back into Kafka (llm.usage.events)
    using api_key_id as partition key. Safe to re-run (idempotent via usage_logs.request_id).
#>
param(
    [string]$NdjsonPath = "c:\TokenGate\logs\usage-fallback.ndjson"
)

$ErrorActionPreference = "Stop"
if (!(Test-Path $NdjsonPath)) {
    throw "NDJSON fallback file not found: $NdjsonPath"
}

$lines = Get-Content -Path $NdjsonPath -Encoding UTF8 | ForEach-Object { $_.TrimStart([char]0xFEFF).Trim() } | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }
if ($lines.Count -eq 0) {
    Write-Host '{"replayed":0,"status":"EMPTY"}'
    exit 0
}

$keyedLines = New-Object System.Collections.Generic.List[string]
foreach ($line in $lines) {
    $obj = $line | ConvertFrom-Json
    $key = if ($null -ne $obj.api_key_id) { [string]$obj.api_key_id } else { "0" }
    $keyedLines.Add("$key|$line")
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
    throw "Failed to replay NDJSON events into Kafka (exitCode=$exitCode)"
}

Write-Host (([PSCustomObject]@{ replayed = $lines.Count; status = "OK" }) | ConvertTo-Json -Compress)
