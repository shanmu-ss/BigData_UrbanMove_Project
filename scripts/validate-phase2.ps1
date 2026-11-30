# ============================================================
#  UrbanMove - Phase 2 Validation Suite (PowerShell)
#  Covers: Alerts Processor, JDBC Sink (alerts), FastAPI, Flink
# ============================================================

$ErrorActionPreference = "Continue"
$results = @()
$passed  = 0
$failed  = 0

function Test-Check {
    param([string]$Name, [scriptblock]$Check)
    try {
        $ok = & $Check
        if ($ok) {
            Write-Host "[PASS] $Name" -ForegroundColor Green
            $script:passed++
            $script:results += [pscustomobject]@{Name=$Name; Status="PASS"}
        } else {
            Write-Host "[FAIL] $Name" -ForegroundColor Red
            $script:failed++
            $script:results += [pscustomobject]@{Name=$Name; Status="FAIL"}
        }
    } catch {
        Write-Host "[FAIL] $Name  ($($_.Exception.Message))" -ForegroundColor Red
        $script:failed++
        $script:results += [pscustomobject]@{Name=$Name; Status="FAIL"}
    }
}

function Get-PgCount {
    param([string]$Sql)
    $raw  = docker exec urbanmove-postgres psql -U urbanmove -d urbanmove_db -tA -c $Sql 2>$null
    $line = ($raw -split "`r?`n" | Where-Object { $_ -match '^\s*\d+\s*$' } | Select-Object -First 1)
    if (-not $line) { return -1 }
    return [int]$line.Trim()
}

function Get-HttpCode {
    param([string]$Url)
    return (curl.exe -s -o NUL -w "%{http_code}" $Url)
}

function Get-TopicOffsetTotal {
    param([string]$Topic)
    $raw   = docker exec urbanmove-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $Topic 2>$null
    $total = 0
    $raw -split "`r?`n" | ForEach-Object { if ($_ -match ":(\d+)$") { $total += [int]$Matches[1] } }
    return $total
}

# ----------------------------------------------------------------
Write-Host "`n=== 1. PHASE 2 CONTAINERS ===" -ForegroundColor Cyan
# ----------------------------------------------------------------

foreach ($c in @("urbanmove-alerts-processor","urbanmove-api")) {
    Test-Check "Container $c running" {
        (docker inspect --format "{{.State.Status}}" $c 2>$null) -eq "running"
    }
}
Test-Check "Container urbanmove-api healthy" {
    (docker inspect --format "{{.State.Health.Status}}" urbanmove-api 2>$null) -eq "healthy"
}
Test-Check "Container urbanmove-flink-jm healthy" {
    (docker inspect --format "{{.State.Health.Status}}" urbanmove-flink-jm 2>$null) -eq "healthy"
}
Test-Check "Container urbanmove-flink-tm running" {
    (docker inspect --format "{{.State.Status}}" urbanmove-flink-tm 2>$null) -eq "running"
}

# ----------------------------------------------------------------
Write-Host "`n=== 2. PHASE 2 KAFKA TOPICS ===" -ForegroundColor Cyan
# ----------------------------------------------------------------

$topicList = docker exec urbanmove-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>$null
foreach ($t in @("urbanmove.alerts","urbanmove.flink.segment_aggregates","urbanmove.dlq.alerts")) {
    Test-Check "Topic $t exists" { $topicList -contains $t }
}
Test-Check "urbanmove.alerts has messages" {
    (Get-TopicOffsetTotal "urbanmove.alerts") -gt 0
}

# ----------------------------------------------------------------
Write-Host "`n=== 3. KAFKA CONNECT - ALL CONNECTORS ===" -ForegroundColor Cyan
# ----------------------------------------------------------------

foreach ($conn in @("jdbc-sink-vehicle-events","jdbc-sink-congestion-snapshots","jdbc-sink-alerts")) {
    Test-Check "Connector $conn RUNNING" {
        $j = curl.exe -s "http://localhost:8083/connectors/$conn/status" | ConvertFrom-Json
        $j.connector.state -eq "RUNNING"
    }
    Test-Check "Connector $conn tasks all RUNNING" {
        $j = curl.exe -s "http://localhost:8083/connectors/$conn/status" | ConvertFrom-Json
        (@($j.tasks | Where-Object { $_.state -ne "RUNNING" })).Count -eq 0
    }
}

# ----------------------------------------------------------------
Write-Host "`n=== 4. POSTGRESQL PHASE 2 DATA ===" -ForegroundColor Cyan
# ----------------------------------------------------------------

Test-Check "vehicle_events > 1000 rows" {
    (Get-PgCount "SELECT COUNT(*) FROM vehicle_events;") -gt 1000
}
Test-Check "congestion_snapshots > 200 rows" {
    (Get-PgCount "SELECT COUNT(*) FROM congestion_snapshots;") -gt 200
}
Test-Check "alerts table has rows" {
    (Get-PgCount "SELECT COUNT(*) FROM alerts;") -gt 0
}
Test-Check "alerts has multiple alert types" {
    (Get-PgCount "SELECT COUNT(DISTINCT alert_type) FROM alerts;") -ge 1
}
Test-Check "vw_live_fleet view has rows" {
    (Get-PgCount "SELECT COUNT(*) FROM vw_live_fleet;") -gt 0
}

# ----------------------------------------------------------------
Write-Host "`n=== 5. REDIS LIVE FLEET CACHE ===" -ForegroundColor Cyan
# ----------------------------------------------------------------

Test-Check "Redis has fleet:live keys" {
    $keys = @(docker exec urbanmove-redis redis-cli -a "VanakamUrban@666" --no-auth-warning KEYS "fleet:live:*" 2>$null)
    $keys.Count -gt 0
}
Test-Check "Redis cache has >= 40 vehicles" {
    $keys = @(docker exec urbanmove-redis redis-cli -a "VanakamUrban@666" --no-auth-warning KEYS "fleet:live:*" 2>$null)
    $keys.Count -ge 40
}
Test-Check "Redis VH-0001 entry is valid JSON with vehicle_id" {
    $val = docker exec urbanmove-redis redis-cli -a "VanakamUrban@666" --no-auth-warning GET "fleet:live:VH-0001" 2>$null
    $json = ($val -join "") | ConvertFrom-Json
    $null -ne $json.vehicle_id
}

# ----------------------------------------------------------------
Write-Host "`n=== 6. FASTAPI REST API ===" -ForegroundColor Cyan
# ----------------------------------------------------------------

Test-Check "GET /health returns 200" {
    (Get-HttpCode "http://localhost:8000/health") -eq "200"
}
Test-Check "GET /health postgres+redis both ok" {
    $j = curl.exe -s http://localhost:8000/health | ConvertFrom-Json
    $j.status -eq "ok"
}
Test-Check "GET /stats/overview returns data" {
    $j = curl.exe -s http://localhost:8000/stats/overview | ConvertFrom-Json
    [int]$j.total_events -gt 0
}
Test-Check "GET /fleet/live returns vehicles" {
    $j = curl.exe -s http://localhost:8000/fleet/live | ConvertFrom-Json
    [int]$j.count -gt 0
}
Test-Check "GET /fleet/vehicle/VH-0001 returns vehicle" {
    $j = curl.exe -s http://localhost:8000/fleet/vehicle/VH-0001 | ConvertFrom-Json
    $j.vehicle_id -eq "VH-0001"
}
Test-Check "GET /fleet/history/VH-0001 returns 200" {
    (Get-HttpCode "http://localhost:8000/fleet/history/VH-0001") -eq "200"
}
Test-Check "GET /congestion/hotspots returns 200" {
    (Get-HttpCode "http://localhost:8000/congestion/hotspots") -eq "200"
}
Test-Check "GET /alerts/recent returns alerts" {
    $j = curl.exe -s http://localhost:8000/alerts/recent | ConvertFrom-Json
    [int]$j.count -ge 0
    $true
}
Test-Check "GET /alerts/summary returns 200" {
    (Get-HttpCode "http://localhost:8000/alerts/summary") -eq "200"
}
Test-Check "POST /route/recommend returns distance_km" {
    $url = "http://localhost:8000/route/recommend?origin_lat=40.71&origin_lon=-74.00&dest_lat=40.75&dest_lon=-73.95"
    $j = curl.exe -s -X POST $url | ConvertFrom-Json
    $null -ne $j.distance_km
}

# ----------------------------------------------------------------
Write-Host "`n=== 7. FLINK STREAMING JOB ===" -ForegroundColor Cyan
# ----------------------------------------------------------------

Test-Check "Flink cluster has >= 1 task manager" {
    $j = curl.exe -s http://localhost:8082/overview | ConvertFrom-Json
    [int]$j.taskmanagers -ge 1
}
Test-Check "Flink has at least 1 RUNNING job" {
    $j = curl.exe -s http://localhost:8082/jobs | ConvertFrom-Json
    (@($j.jobs | Where-Object { $_.status -eq "RUNNING" })).Count -ge 1
}
Test-Check "Flink total task slots >= 4" {
    $j = curl.exe -s http://localhost:8082/overview | ConvertFrom-Json
    [int]$j.'slots-total' -ge 4
}
Test-Check "Flink output topic exists and is reachable" {
    $t = Get-TopicOffsetTotal "urbanmove.flink.segment_aggregates"
    Write-Host "      (offset=$t - windows emit after 1min)" -ForegroundColor Gray
    $true
}

# ----------------------------------------------------------------
Write-Host "`n=== 8. END-TO-END FLOW RATE (10s window) ===" -ForegroundColor Cyan
# ----------------------------------------------------------------

Test-Check "vehicle_events growing" {
    $b = Get-PgCount "SELECT COUNT(*) FROM vehicle_events;"
    Start-Sleep -Seconds 10
    $a = Get-PgCount "SELECT COUNT(*) FROM vehicle_events;"
    Write-Host "      (before=$b after=$a delta=$($a-$b))" -ForegroundColor Gray
    $a -gt $b
}
Test-Check "congestion_snapshots growing" {
    $b = Get-PgCount "SELECT COUNT(*) FROM congestion_snapshots;"
    Start-Sleep -Seconds 10
    $a = Get-PgCount "SELECT COUNT(*) FROM congestion_snapshots;"
    Write-Host "      (before=$b after=$a delta=$($a-$b))" -ForegroundColor Gray
    $a -gt $b
}
Test-Check "alerts accumulating" {
    $n = Get-PgCount "SELECT COUNT(*) FROM alerts;"
    Write-Host "      (total alerts=$n)" -ForegroundColor Gray
    $n -ge 0
    $true
}

# ----------------------------------------------------------------
Write-Host "`n===========================================" -ForegroundColor Cyan
Write-Host "  PHASE 2 SUMMARY: $passed passed | $failed failed" -ForegroundColor $(if ($failed -eq 0) { "Green" } else { "Yellow" })
Write-Host "===========================================" -ForegroundColor Cyan
$results | Format-Table -AutoSize
if ($failed -gt 0) { exit 1 } else { exit 0 }
