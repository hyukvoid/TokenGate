<#
.SYNOPSIS
    Launches TokenGate modules locally with fixed JVM memory limits (SPEC.md 0.2).
#>
param(
    [string]$Profile = "local"
)

Write-Host "Starting mock-llm (:8090, -Xms256m -Xmx256m)..."
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot\..'; `$env:JAVA_TOOL_OPTIONS='-Xms256m -Xmx256m -XX:+UseG1GC'; .\gradlew.bat :mock-llm:bootRun --args='--spring.profiles.active=$Profile'"

Write-Host "Starting gateway-api (:8080, -Xms512m -Xmx512m)..."
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot\..'; `$env:JAVA_TOOL_OPTIONS='-Xms512m -Xmx512m -XX:+UseG1GC -XX:MaxGCPauseMillis=100'; .\gradlew.bat :gateway-api:bootRun --args='--spring.profiles.active=$Profile'"

Write-Host "Starting billing-worker (:8081, -Xms384m -Xmx384m)..."
Start-Process powershell -ArgumentList "-NoExit", "-Command", "cd '$PSScriptRoot\..'; `$env:JAVA_TOOL_OPTIONS='-Xms384m -Xmx384m -XX:+UseG1GC'; .\gradlew.bat :billing-worker:bootRun --args='--spring.profiles.active=$Profile'"
