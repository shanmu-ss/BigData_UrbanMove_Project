# ============================================================
#  validate-aws.ps1 - Full AWS deployment validation suite
#  Validates: MSK, RDS, ElastiCache, ECS, ALB, API endpoints
#
#  Usage: .\aws\scripts\validate-aws.ps1 [-Region us-east-1]
# ============================================================
param(
    [string]$Region = "us-east-1"
)

$ErrorActionPreference = "Continue"
$ScriptDir   = $PSScriptRoot
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $ScriptDir)
$TfDir       = "$ProjectRoot\aws\terraform"

# ============================================================
#  Helpers
# ============================================================
$PassCount    = 0
$FailCount    = 0
$WarnCount    = 0
$CheckResults = @()

function Write-Pass {
    param([string]$Msg)
    Write-Host "  [PASS] $Msg" -ForegroundColor Green
    $script:PassCount++
    $script:CheckResults += [PSCustomObject]@{ Result="PASS"; Check=$Msg }
}

function Write-Fail {
    param([string]$Msg)
    Write-Host "  [FAIL] $Msg" -ForegroundColor Red
    $script:FailCount++
    $script:CheckResults += [PSCustomObject]@{ Result="FAIL"; Check=$Msg }
}

function Write-Warn {
    param([string]$Msg)
    Write-Host "  [WARN] $Msg" -ForegroundColor Yellow
    $script:WarnCount++
    $script:CheckResults += [PSCustomObject]@{ Result="WARN"; Check=$Msg }
}

function Write-Section {
    param([string]$Title)
    Write-Host ""
    Write-Host "=== $Title ===" -ForegroundColor Cyan
}

function Get-ApiStatus {
    param([string]$Url, [int]$TimeoutSec = 10)
    try {
        $r = Invoke-WebRequest -Uri $Url -TimeoutSec $TimeoutSec -ErrorAction Stop
        return $r.StatusCode
    } catch [System.Net.WebException] {
        if ($_.Exception.Response) {
            return [int]$_.Exception.Response.StatusCode
        }
        return 0
    } catch {
        return 0
    }
}

function Get-ApiJson {
    param([string]$Url, [int]$TimeoutSec = 10)
    try {
        return Invoke-RestMethod -Uri $Url -TimeoutSec $TimeoutSec -ErrorAction Stop
    } catch {
        return $null
    }
}

# ============================================================
Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "  UrbanMove AWS Validation Suite" -ForegroundColor Cyan
Write-Host "  $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

# --- Read Terraform outputs ---
Write-Section "Reading Terraform Outputs"
Set-Location $TfDir

try {
    $tf = terraform output -json | ConvertFrom-Json
    Write-Pass "terraform output readable"
} catch {
    Write-Fail "terraform output failed: $_"
    exit 1
}

$AlbDns      = $tf.alb_dns_name.value
$EcsCluster  = $tf.ecs_cluster_name.value
$MskBrokers  = $tf.msk_bootstrap_brokers_plaintext.value
$RdsHost     = $tf.rds_host.value
$RdsDb       = $tf.rds_db_name.value
$RdsUser     = $tf.rds_username.value
$DbSecretArn = $tf.db_secret_arn.value
$NamePrefix  = $EcsCluster -replace "-cluster$", ""
$ApiBase     = "http://$AlbDns"

Write-Host "  ALB     : $ApiBase" -ForegroundColor Gray
Write-Host "  Cluster : $EcsCluster" -ForegroundColor Gray
Write-Host "  RDS     : $RdsHost" -ForegroundColor Gray

Set-Location $ProjectRoot

# ============================================================
#  SECTION 1: Core AWS Resources
# ============================================================
Write-Section "1. Core AWS Resources"

# ECS Cluster
$clusterStatus = (aws ecs describe-clusters --clusters $EcsCluster --query "clusters[0].status" --output text 2>&1).Trim()
if ($clusterStatus -eq "ACTIVE") {
    Write-Pass "ECS cluster ACTIVE: $EcsCluster"
} else {
    Write-Fail "ECS cluster not ACTIVE (status=$clusterStatus)"
}

# MSK Cluster
$mskState = (aws kafka list-clusters `
    --query "ClusterInfoList[?ClusterName=='${NamePrefix}-kafka'].State" `
    --output text --region $Region 2>&1).Trim()
if ($mskState -eq "ACTIVE") {
    Write-Pass "MSK cluster ACTIVE"
} else {
    Write-Warn "MSK cluster state: $mskState (may still be creating - takes ~20min)"
}

# RDS Instance
$rdsState = (aws rds describe-db-instances `
    --query "DBInstances[?DBInstanceIdentifier=='${NamePrefix}-postgres'].DBInstanceStatus" `
    --output text --region $Region 2>&1).Trim()
if ($rdsState -eq "available") {
    Write-Pass "RDS instance available"
} else {
    Write-Warn "RDS status: $rdsState"
}

# ElastiCache
$redisState = (aws elasticache describe-replication-groups `
    --query "ReplicationGroups[?ReplicationGroupId=='${NamePrefix}-redis'].Status" `
    --output text --region $Region 2>&1).Trim()
if ($redisState -eq "available") {
    Write-Pass "ElastiCache Redis available"
} else {
    Write-Warn "ElastiCache status: $redisState"
}

# ALB
$albState = (aws elbv2 describe-load-balancers `
    --query "LoadBalancers[?LoadBalancerName=='${NamePrefix}-alb'].State.Code" `
    --output text --region $Region 2>&1).Trim()
if ($albState -eq "active") {
    Write-Pass "ALB active"
} else {
    Write-Warn "ALB state: $albState"
}

# ============================================================
#  SECTION 2: ECS Services
# ============================================================
Write-Section "2. ECS Services"

$ExpectedServices = @("simulator", "alerts-processor", "api", "kafka-connect", "flink-jm", "flink-tm")

foreach ($svc in $ExpectedServices) {
    $svcName = "${NamePrefix}-${svc}"
    $svcJson = aws ecs describe-services --cluster $EcsCluster --services $svcName --output json 2>&1
    $svcInfo = $svcJson | ConvertFrom-Json

    if ($svcInfo.services -and $svcInfo.services[0].status -eq "ACTIVE") {
        $running = $svcInfo.services[0].runningCount
        $desired = $svcInfo.services[0].desiredCount
        $pending = $svcInfo.services[0].pendingCount
        if ($running -ge $desired) {
            Write-Pass "$svc : $running/$desired tasks running"
        } else {
            Write-Warn "$svc : $running/$desired tasks running (pending=$pending)"
        }
    } else {
        Write-Fail "$svc : service not found or not ACTIVE"
    }
}

# ============================================================
#  SECTION 3: ALB Target Group Health
# ============================================================
Write-Section "3. ALB Target Group Health"

$tgArn = (aws elbv2 describe-target-groups `
    --query "TargetGroups[?TargetGroupName=='${NamePrefix}-api-tg'].TargetGroupArn" `
    --output text --region $Region 2>&1).Trim()

if ($tgArn -and $tgArn -ne "None" -and $tgArn -ne "") {
    $healthJson = aws elbv2 describe-target-health --target-group-arn $tgArn --output json 2>&1
    $health = $healthJson | ConvertFrom-Json

    $healthyCount   = @($health.TargetHealthDescriptions | Where-Object { $_.TargetHealth.State -eq "healthy" }).Count
    $unhealthyCount = @($health.TargetHealthDescriptions | Where-Object { $_.TargetHealth.State -ne "healthy" }).Count

    if ($healthyCount -ge 1) {
        Write-Pass "ALB target group: $healthyCount healthy, $unhealthyCount unhealthy"
    } else {
        Write-Fail "ALB target group: 0 healthy targets ($unhealthyCount unhealthy)"
    }
} else {
    Write-Warn "Could not find target group ARN for ${NamePrefix}-api-tg"
}

# ============================================================
#  SECTION 4: API Endpoints
# ============================================================
Write-Section "4. API Health + Endpoints"

# Wait up to 60s for API
$apiUp = $false
for ($i = 0; $i -lt 6; $i++) {
    $code = Get-ApiStatus "$ApiBase/health"
    if ($code -eq 200) {
        $apiUp = $true
        break
    }
    Write-Host "    Waiting for API... (attempt $($i+1)/6)" -ForegroundColor Gray
    Start-Sleep -Seconds 10
}

if ($apiUp) {
    Write-Pass "GET /health -> 200"
} else {
    Write-Fail "GET /health not responding after 60s"
}

$ApiTests = @(
    @{ Method = "GET";  Path = "/stats/overview";            Expect = @(200) },
    @{ Method = "GET";  Path = "/fleet/live";                Expect = @(200) },
    @{ Method = "GET";  Path = "/fleet/vehicle/V001";        Expect = @(200,404) },
    @{ Method = "GET";  Path = "/fleet/history/V001";        Expect = @(200,404) },
    @{ Method = "GET";  Path = "/congestion/hotspots";       Expect = @(200) },
    @{ Method = "GET";  Path = "/congestion/segment/SEG001"; Expect = @(200,404) },
    @{ Method = "GET";  Path = "/alerts/recent";             Expect = @(200) },
    @{ Method = "GET";  Path = "/alerts/summary";            Expect = @(200) },
    @{ Method = "POST"; Path = "/route/recommend";           Expect = @(200);
       Body = '{"origin_segment_id":"SEG001","destination_segment_id":"SEG050"}' }
)

foreach ($t in $ApiTests) {
    $code = 0
    try {
        if ($t.Method -eq "GET") {
            $r    = Invoke-WebRequest -Uri "$ApiBase$($t.Path)" -TimeoutSec 10 -ErrorAction Stop
            $code = $r.StatusCode
        } else {
            $r    = Invoke-WebRequest -Uri "$ApiBase$($t.Path)" -Method POST `
                -Body $t.Body -ContentType "application/json" -TimeoutSec 10 -ErrorAction Stop
            $code = $r.StatusCode
        }
    } catch [System.Net.WebException] {
        if ($_.Exception.Response) {
            $code = [int]$_.Exception.Response.StatusCode
        }
    } catch {
        $code = 0
    }

    $expected = @($t.Expect)
    if ($code -in $expected) {
        Write-Pass "$($t.Method) $($t.Path) -> $code"
    } else {
        Write-Fail "$($t.Method) $($t.Path) -> $code (expected $($expected -join ' or '))"
    }
}

# ============================================================
#  SECTION 5: API Data Quality
# ============================================================
Write-Section "5. API Data Quality"

$overview = Get-ApiJson "$ApiBase/stats/overview"
if ($overview) {
    if ($overview.total_vehicles -gt 0) {
        Write-Pass "overview.total_vehicles = $($overview.total_vehicles)"
    } else {
        Write-Warn "overview.total_vehicles = 0 (simulator may not have run long enough)"
    }

    if ($overview.total_events -gt 0) {
        Write-Pass "overview.total_events = $($overview.total_events)"
    } else {
        Write-Warn "overview.total_events = 0 (no events in DB yet)"
    }

    if ($null -ne $overview.total_alerts) {
        Write-Pass "overview.total_alerts = $($overview.total_alerts)"
    } else {
        Write-Warn "overview.total_alerts field missing"
    }
} else {
    Write-Fail "Could not parse /stats/overview response"
}

$live = Get-ApiJson "$ApiBase/fleet/live"
if ($live) {
    $vCount = 0
    if ($live -is [array]) {
        $vCount = $live.Count
    } elseif ($live.vehicles) {
        $vCount = $live.vehicles.Count
    }
    if ($vCount -gt 0) {
        Write-Pass "Fleet live: $vCount vehicles visible"
    } else {
        Write-Warn "Fleet live: 0 vehicles (Redis cache may be empty)"
    }
} else {
    Write-Fail "Could not parse /fleet/live response"
}

$alerts = Get-ApiJson "$ApiBase/alerts/recent"
if ($alerts) {
    $aCount = 0
    if ($alerts -is [array]) {
        $aCount = $alerts.Count
    }
    if ($aCount -gt 0) {
        Write-Pass "Recent alerts: $aCount alerts returned"
    } else {
        Write-Warn "Recent alerts: 0 (alerts-processor may still be starting)"
    }
} else {
    Write-Fail "Could not parse /alerts/recent response"
}

# ============================================================
#  SECTION 6: Kafka Connect
# ============================================================
Write-Section "6. Kafka Connect Connectors"

$connectTasksJson = aws ecs list-tasks `
    --cluster $EcsCluster `
    --service-name "${NamePrefix}-kafka-connect" `
    --desired-status RUNNING `
    --query "taskArns" `
    --output json 2>&1
$connectTasks = $connectTasksJson | ConvertFrom-Json

$connectCount = @($connectTasks).Count
if ($connectCount -gt 0) {
    Write-Pass "kafka-connect: $connectCount task(s) running"

    # Try ECS Exec to query Connect REST API
    try {
        $curlResult = aws ecs execute-command `
            --cluster $EcsCluster `
            --task $connectTasks[0] `
            --container kafka-connect `
            --command "curl -s http://localhost:8083/connectors" `
            --non-interactive `
            --output json 2>&1 | ConvertFrom-Json

        $connectorsRaw = $curlResult.session.value
        $connectors    = $connectorsRaw | ConvertFrom-Json -ErrorAction SilentlyContinue

        if ($connectors -and @($connectors).Count -ge 1) {
            Write-Pass "Kafka Connect REST API: $(@($connectors).Count) connector(s) registered"
            foreach ($c in $connectors) {
                Write-Pass "  Connector registered: $c"
            }
        } else {
            Write-Warn "Kafka Connect: 0 connectors registered (run deploy.ps1 step 6)"
        }
    } catch {
        Write-Warn "Could not query Connect REST API via ECS Exec: $_"
    }
} else {
    Write-Fail "kafka-connect: no running tasks"
}

# ============================================================
#  SECTION 7: Flink
# ============================================================
Write-Section "7. Flink Job Manager + Task Manager"

$flinkJmJson  = aws ecs list-tasks `
    --cluster $EcsCluster `
    --service-name "${NamePrefix}-flink-jm" `
    --desired-status RUNNING `
    --query "taskArns" `
    --output json 2>&1
$flinkJmTasks = $flinkJmJson | ConvertFrom-Json

if (@($flinkJmTasks).Count -gt 0) {
    Write-Pass "flink-jm: $(@($flinkJmTasks).Count) task(s) running"
} else {
    Write-Fail "flink-jm: no running tasks"
}

$flinkTmJson  = aws ecs list-tasks `
    --cluster $EcsCluster `
    --service-name "${NamePrefix}-flink-tm" `
    --desired-status RUNNING `
    --query "taskArns" `
    --output json 2>&1
$flinkTmTasks = $flinkTmJson | ConvertFrom-Json

if (@($flinkTmTasks).Count -gt 0) {
    Write-Pass "flink-tm: $(@($flinkTmTasks).Count) task(s) running"
} else {
    Write-Fail "flink-tm: no running tasks"
}

# ============================================================
#  SECTION 8: S3 Buckets
# ============================================================
Write-Section "8. S3 Buckets"

$FlinkBucket = $tf.flink_checkpoint_bucket.value
$MskBucket   = $tf.msk_logs_bucket.value

foreach ($bucket in @($FlinkBucket, $MskBucket)) {
    aws s3api head-bucket --bucket $bucket --region $Region 2>&1 | Out-Null
    if ($LASTEXITCODE -eq 0) {
        Write-Pass "S3 bucket exists: $bucket"
    } else {
        Write-Fail "S3 bucket missing: $bucket"
    }
}

$checkpointList = aws s3 ls "s3://$FlinkBucket/checkpoints/" --region $Region 2>&1
if ($LASTEXITCODE -eq 0 -and $checkpointList) {
    Write-Pass "Flink checkpoint directory exists in S3"
} else {
    Write-Warn "No Flink checkpoints yet in S3 (job may not have started)"
}

# ============================================================
#  SECTION 9: CloudWatch Alarms
# ============================================================
Write-Section "9. CloudWatch Alarms"

$alarmsJson = aws cloudwatch describe-alarms `
    --alarm-name-prefix $NamePrefix `
    --query "MetricAlarms[].{Name:AlarmName,State:StateValue}" `
    --output json --region $Region 2>&1
$alarms = $alarmsJson | ConvertFrom-Json

if (@($alarms).Count -gt 0) {
    Write-Pass "CloudWatch: $(@($alarms).Count) alarms configured"

    $okCount     = @($alarms | Where-Object { $_.State -eq "OK" }).Count
    $alarmCount  = @($alarms | Where-Object { $_.State -eq "ALARM" }).Count
    $insuffCount = @($alarms | Where-Object { $_.State -eq "INSUFFICIENT_DATA" }).Count

    if ($alarmCount -gt 0) {
        Write-Fail "CloudWatch: $alarmCount alarm(s) currently in ALARM state"
    } else {
        Write-Pass "CloudWatch: $okCount OK, $insuffCount INSUFFICIENT_DATA (no active alarms)"
    }
} else {
    Write-Warn "No CloudWatch alarms found with prefix $NamePrefix"
}

# ============================================================
#  SECTION 10: ECR Image Availability
# ============================================================
Write-Section "10. ECR Image Availability"

$EcrRepos = @("simulator", "alerts-processor", "api", "kafka-connect", "flink")
foreach ($repo in $EcrRepos) {
    $repoName  = "${NamePrefix}/${repo}"
    $imagesJson = aws ecr list-images `
        --repository-name $repoName `
        --query "imageIds[?imageTag=='latest']" `
        --output json --region $Region 2>&1
    $images = $imagesJson | ConvertFrom-Json

    if (@($images).Count -gt 0) {
        Write-Pass "ECR $($repo) - latest tag present"
    } else {
        Write-Warn "ECR $($repo) - no latest image (run push-images.ps1)"
    }
}

# ============================================================
#  SECTION 11: End-to-End Data Flow
# ============================================================
Write-Section "11. End-to-End Data Flow"

Start-Sleep -Seconds 5

$overview2 = Get-ApiJson "$ApiBase/stats/overview"
if ($overview2 -and $overview -and ($overview2.total_events -gt $overview.total_events)) {
    Write-Pass "Data is flowing: total_events increased from $($overview.total_events) to $($overview2.total_events)"
} elseif ($overview2 -and $overview2.total_events -gt 0) {
    Write-Warn "total_events=$($overview2.total_events) but no change detected in this check window"
} else {
    Write-Warn "Cannot confirm active data flow (events=0 or API unavailable)"
}

$hotspots = Get-ApiJson "$ApiBase/congestion/hotspots"
if ($hotspots -and ($hotspots -is [array]) -and $hotspots.Count -gt 0) {
    Write-Pass "Congestion hotspots: $($hotspots.Count) segment(s) with data"
} else {
    Write-Warn "No congestion hotspots yet (Flink aggregation may not have completed a window)"
}

# ============================================================
#  SUMMARY
# ============================================================
Write-Host ""
Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "  VALIDATION SUMMARY" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

$Total = $PassCount + $FailCount + $WarnCount
Write-Host "  Total : $Total checks" -ForegroundColor White
Write-Host "  PASS  : $PassCount"    -ForegroundColor Green
Write-Host "  WARN  : $WarnCount"    -ForegroundColor Yellow
Write-Host "  FAIL  : $FailCount"    -ForegroundColor $(if ($FailCount -gt 0) { "Red" } else { "Gray" })

if ($FailCount -gt 0) {
    Write-Host ""
    Write-Host "  Failed checks:" -ForegroundColor Red
    $CheckResults | Where-Object { $_.Result -eq "FAIL" } | ForEach-Object {
        Write-Host "    - $($_.Check)" -ForegroundColor Red
    }
}

if ($WarnCount -gt 0) {
    Write-Host ""
    Write-Host "  Warnings (may resolve as system warms up):" -ForegroundColor Yellow
    $CheckResults | Where-Object { $_.Result -eq "WARN" } | ForEach-Object {
        Write-Host "    - $($_.Check)" -ForegroundColor Yellow
    }
}

Write-Host ""
if ($FailCount -eq 0) {
    Write-Host "  All critical checks PASSED" -ForegroundColor Green
    Write-Host "  API: http://$AlbDns" -ForegroundColor Cyan
} else {
    Write-Host "  $FailCount critical check(s) failed - review output above" -ForegroundColor Red
    exit 1
}
