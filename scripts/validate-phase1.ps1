# ============================================================
#  UrbanMove — Phase 1 Validation Suite (PowerShell)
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
        Write-Host "[FAIL] $Name -- $($_.Exception.Message)" -ForegroundColor Red
        $script:failed++
        $script:results += [pscustomobject]@{Name=$Name; Status="FAIL"}
    }
}

# Helper: run SELECT and return integer
function Get-PgCount {
    param([string]$Sql)
    $raw = docker exec urbanmove-postgres psql -U urbanmove -d urbanmove_db -tA -c $Sql 2>$null
    $line = ($raw -split "`r?`n" | Where-Object { $_ -match '^\s*\d+\s*$' } | Select-Object -First 1)
    if (-not $line) { return -1 }
    return [int]$line.Trim()
}

# Helper: HTTP status code
function Get-HttpCode {
    param([string]$Url)
    return (curl.exe -s -o NUL -w "%{http_code}" $Url)
}

# Helper: sum topic offsets
function Get-TopicOffsetTotal {
    param([string]$Topic)
    $raw = docker exec urbanmove-kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic $Topic 2>$null
    $total = 0
    $raw -split "`r?`n" | ForEach-Object {
        if ($_ -match ":(\d+)$") { $total += [int]$Matches[1] }
    }
    return $total
}

Write-Host "`n=== 1. CONTAINER HEALTH CHECKS ===" -ForegroundColor Cyan

$expectedContainers = @(
    "urbanmove-kafka","urbanmove-kafka-connect","urbanmove-kafka-ui",
    "urbanmove-postgres","urbanmove-redis","urbanmove-prometheus",
    "urbanmove-grafana","urbanmove-flink-jm","urbanmove-flink-tm",
    "urbanmove-simulator"
)
foreach ($c in $expectedContainers) {
    Test-Check "Container $c running" {
        $state = docker inspect --format "{{.State.Status}}" $c 2>$null
        $state -eq "running"
    }
}

$healthContainers = @("urbanmove-kafka","urbanmove-kafka-connect","urbanmove-postgres","urbanmove-redis","urbanmove-flink-jm")
foreach ($c in $healthContainers) {
    Test-Check "Container $c healthy" {
        $h = docker inspect --format "{{.State.Health.Status}}" $c 2>$null
        $h -eq "healthy"
    }
}

Write-Host "`n=== 2. KAFKA TOPICS ===" -ForegroundColor Cyan

$topicList = docker exec urbanmove-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list 2>$null
$expectedTopics = @(
    "urbanmove.vehicle.telemetry",
    "urbanmove.traffic.events",
    "urbanmove.dlq.vehicle-events",
    "urbanmove.dlq.traffic-events"
)
foreach ($t in $expectedTopics) {
    Test-Check "Topic $t exists" {
        $topicList -contains $t
    }
}

Test-Check "Topic urbanmove.vehicle.telemetry has messages" {
    (Get-TopicOffsetTotal "urbanmove.vehicle.telemetry") -gt 0
}
Test-Check "Topic urbanmove.traffic.events has messages" {
    (Get-TopicOffsetTotal "urbanmove.traffic.events") -gt 0
}

Write-Host "`n=== 3. KAFKA CONNECT CONNECTORS ===" -ForegroundColor Cyan

Test-Check "Kafka Connect REST API responding" {
    (Get-HttpCode "http://localhost:8083/") -eq "200"
}

foreach ($conn in @("jdbc-sink-vehicle-events","jdbc-sink-congestion-snapshots")) {
    Test-Check "Connector $conn state RUNNING" {
        $json = curl.exe -s http://localhost:8083/connectors/$conn/status | ConvertFrom-Json
        $json.connector.state -eq "RUNNING"
    }
    Test-Check "Connector $conn all tasks RUNNING" {
        $json = curl.exe -s http://localhost:8083/connectors/$conn/status | ConvertFrom-Json
        ($json.tasks | Where-Object { $_.state -ne "RUNNING" }).Count -eq 0
    }
}

Write-Host "`n=== 4. POSTGRESQL DATA PIPELINE ===" -ForegroundColor Cyan

Test-Check "PostgreSQL accepting connections" {
    docker exec urbanmove-postgres pg_isready -U urbanmove -d urbanmove_db 2>$null | Out-Null
    $LASTEXITCODE -eq 0
}

Test-Check "vehicle_events rows > 0" {
    (Get-PgCount "SELECT COUNT(*) FROM vehicle_events;") -gt 0
}
Test-Check "congestion_snapshots rows > 0" {
    (Get-PgCount "SELECT COUNT(*) FROM congestion_snapshots;") -gt 0
}
Test-Check "vehicles seed rows = 50" {
    (Get-PgCount "SELECT COUNT(*) FROM vehicles;") -eq 50
}
Test-Check "users seed rows = 4" {
    (Get-PgCount "SELECT COUNT(*) FROM users;") -eq 4
}
Test-Check "View vw_live_fleet returns rows" {
    (Get-PgCount "SELECT COUNT(*) FROM vw_live_fleet;") -gt 0
}
Test-Check "View vw_congestion_hotspots executes" {
    (Get-PgCount "SELECT COUNT(*) FROM vw_congestion_hotspots;") -ge 0
}

Write-Host "`n=== 5. DATA FLOW RATE CHECK ===" -ForegroundColor Cyan

Test-Check "vehicle_events rows growing over 10s" {
    $before = Get-PgCount "SELECT COUNT(*) FROM vehicle_events;"
    Start-Sleep -Seconds 10
    $after  = Get-PgCount "SELECT COUNT(*) FROM vehicle_events;"
    Write-Host "      (before=$before, after=$after, delta=$($after-$before))" -ForegroundColor Gray
    $after -gt $before
}

Write-Host "`n=== 6. REDIS ===" -ForegroundColor Cyan

Test-Check "Redis PING OK" {
    $r = docker exec urbanmove-redis redis-cli -a "VanakamUrban@666" --no-auth-warning ping 2>$null
    ($r -join "") -match "PONG"
}

Test-Check "Redis SET/GET roundtrip" {
    docker exec urbanmove-redis redis-cli -a "VanakamUrban@666" --no-auth-warning SET validate:test "ok" 2>$null | Out-Null
    $v = docker exec urbanmove-redis redis-cli -a "VanakamUrban@666" --no-auth-warning GET validate:test 2>$null
    ($v -join "") -match "ok"
}

Write-Host "`n=== 7. HTTP ENDPOINTS ===" -ForegroundColor Cyan

$endpoints = @(
    @{Name="Kafka UI (8080)";       Url="http://localhost:8080/"},
    @{Name="Kafka Connect (8083)";  Url="http://localhost:8083/"},
    @{Name="Flink Web UI (8082)";   Url="http://localhost:8082/overview"},
    @{Name="Prometheus (9090)";     Url="http://localhost:9090/-/healthy"},
    @{Name="Grafana (3000)";        Url="http://localhost:3000/api/health"}
)
foreach ($e in $endpoints) {
    Test-Check "$($e.Name) reachable" {
        (Get-HttpCode $e.Url) -match "^(2|3)\d\d$"
    }
}

Write-Host "`n=== 8. DLQ HEALTH ===" -ForegroundColor Cyan

Test-Check "DLQ urbanmove.dlq.vehicle-events low (<50 msgs)" {
    (Get-TopicOffsetTotal "urbanmove.dlq.vehicle-events") -lt 50
}
Test-Check "DLQ urbanmove.dlq.traffic-events low (<50 msgs)" {
    (Get-TopicOffsetTotal "urbanmove.dlq.traffic-events") -lt 50
}

Write-Host "`n=== 9. FLINK CLUSTER ===" -ForegroundColor Cyan

Test-Check "Flink JobManager overview reachable" {
    $j = curl.exe -s http://localhost:8082/overview | ConvertFrom-Json
    $j.'taskmanagers' -ge 1
}
Test-Check "Flink has >=1 task slot available" {
    $j = curl.exe -s http://localhost:8082/overview | ConvertFrom-Json
    $j.'slots-total' -ge 1
}

Write-Host "`n===========================================" -ForegroundColor Cyan
Write-Host "  SUMMARY: $passed passed | $failed failed" -ForegroundColor $(if ($failed -eq 0) { "Green" } else { "Yellow" })
Write-Host "===========================================" -ForegroundColor Cyan

$results | Format-Table -AutoSize

if ($failed -gt 0) { exit 1 } else { exit 0 }
