# ============================================================
#  deploy.ps1 - Full UrbanMove AWS Deployment Automation
#
#  Steps:
#    1.  terraform init / plan / apply
#    2.  Build + push Docker images to ECR
#    3.  Wait for the Kafka ECS service to be ready
#          (topics are auto-created by the broker startup script;
#           no external kafka-topics.sh call needed or possible)
#    4.  Wait for ECS services to stabilize (kafka first, then the rest)
#    5.  Verify RDS schema (API container runs init_db.sql on startup)
#    6.  Verify Kafka Connect connectors (auto-registered by entrypoint)
#    7.  Verify Flink SQL job is RUNNING (auto-submitted by entrypoint)
#    8.  Smoke-test the API
#
#  Usage:
#    .\aws\scripts\deploy.ps1 [-Region us-east-1] [-AutoApprove] [-SkipBuild]
# ============================================================
param(
    [string]$Region      = "us-east-1",
    [switch]$AutoApprove,
    [switch]$SkipBuild,
    [switch]$SkipTerraform
)

$ErrorActionPreference = "Stop"
$ScriptDir   = $PSScriptRoot
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $ScriptDir)
$TfDir       = "$ProjectRoot\aws\terraform"

function Write-Step {
    param([int]$N, [string]$Msg)
    Write-Host ""
    Write-Host "============================================================" -ForegroundColor Cyan
    Write-Host "  STEP $N : $Msg" -ForegroundColor Cyan
    Write-Host "============================================================" -ForegroundColor Cyan
}

function Invoke-Checked {
    param([string]$Desc, [scriptblock]$Cmd)
    Write-Host "  >> $Desc" -ForegroundColor Gray
    & $Cmd
    if ($LASTEXITCODE -ne 0) {
        Write-Host "FAILED: $Desc" -ForegroundColor Red
        exit 1
    }
}

function Wait-EcsService {
    param([string]$Cluster, [string]$Service, [int]$TimeoutSec = 300)
    Write-Host "    Waiting for ECS service $Service to stabilize..." -ForegroundColor Gray
    $deadline = (Get-Date).AddSeconds($TimeoutSec)
    while ((Get-Date) -lt $deadline) {
        $svc = aws ecs describe-services --cluster $Cluster --services $Service | ConvertFrom-Json
        $s = $svc.services[0]
        if ($s.runningCount -ge $s.desiredCount -and $s.pendingCount -eq 0) {
            Write-Host "    Service $Service is stable ($($s.runningCount)/$($s.desiredCount) running)" -ForegroundColor Green
            return $true
        }
        Write-Host "    ... $($s.runningCount)/$($s.desiredCount) running, $($s.pendingCount) pending" -ForegroundColor Gray
        Start-Sleep -Seconds 15
    }
    Write-Host "    TIMEOUT: $Service did not stabilize within ${TimeoutSec}s" -ForegroundColor Red
    return $false
}

# ============================================================
Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "  UrbanMove - AWS Deployment" -ForegroundColor Cyan
Write-Host "  $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

# --- Pre-flight checks ---
Write-Step 0 "Pre-flight checks"

foreach ($tool in @("aws", "terraform", "docker")) {
    $found = Get-Command $tool -ErrorAction SilentlyContinue
    if ($found) {
        Write-Host "  [OK] $tool" -ForegroundColor Green
    } else {
        Write-Host "  [MISSING] $tool - please install it" -ForegroundColor Red
        exit 1
    }
}

$psqlFound = Get-Command "psql" -ErrorAction SilentlyContinue
if ($psqlFound) {
    Write-Host "  [OK] psql" -ForegroundColor Green
} else {
    Write-Host "  [WARN] psql not found - RDS schema init will be skipped" -ForegroundColor Yellow
}

$AccountId = (aws sts get-caller-identity --query Account --output text).Trim()
$CallerArn = (aws sts get-caller-identity --query Arn --output text).Trim()
Write-Host "  Account : $AccountId" -ForegroundColor Green
Write-Host "  Caller  : $CallerArn" -ForegroundColor Green
Write-Host "  Region  : $Region" -ForegroundColor Green

# --- Step 1: Terraform ---
if (-not $SkipTerraform) {
    Write-Step 1 "Terraform init / plan / apply"
    Set-Location $TfDir

    if (-not (Test-Path "terraform.tfvars")) {
        Write-Host "  ERROR: terraform.tfvars not found in $TfDir" -ForegroundColor Red
        Write-Host "  Copy terraform.tfvars.example to terraform.tfvars and fill in values." -ForegroundColor Yellow
        exit 1
    }

    Invoke-Checked "terraform init" { terraform init -upgrade }
    Invoke-Checked "terraform validate" { terraform validate }

    if ($AutoApprove) {
        Invoke-Checked "terraform apply" { terraform apply -auto-approve }
    } else {
        terraform plan -out=tfplan
        if ($LASTEXITCODE -ne 0) {
            Write-Host "terraform plan failed" -ForegroundColor Red
            exit 1
        }
        $confirm = Read-Host "`nReview the plan above. Apply? (yes/no)"
        if ($confirm -ne "yes") {
            Write-Host "Deployment cancelled."
            exit 0
        }
        Invoke-Checked "terraform apply" { terraform apply tfplan }
    }

    Write-Host "  Terraform apply complete" -ForegroundColor Green
    Set-Location $ProjectRoot
} else {
    Write-Host "  Skipping Terraform (-SkipTerraform)" -ForegroundColor Yellow
    Set-Location $TfDir
}

# --- Collect Terraform outputs ---
Write-Host ""
Write-Host "  Reading Terraform outputs..." -ForegroundColor Gray
Set-Location $TfDir
$tf = terraform output -json | ConvertFrom-Json

$AlbDns          = $tf.alb_dns_name.value
$EcsCluster      = $tf.ecs_cluster_name.value
$KafkaBootstrap  = $tf.kafka_bootstrap_brokers.value   # "kafka:9092" — ECS Service Connect
$RdsHost         = $tf.rds_host.value
$RdsDb           = $tf.rds_db_name.value
$RdsUser         = $tf.rds_username.value
$DbSecretArn     = $tf.db_secret_arn.value
$NamePrefix      = $EcsCluster -replace "-cluster$", ""

Write-Host "  ALB       : http://$AlbDns" -ForegroundColor Green
Write-Host "  Cluster   : $EcsCluster" -ForegroundColor Green
Write-Host "  Kafka     : $KafkaBootstrap (ECS Service Connect — intra-cluster only)" -ForegroundColor Green
Write-Host "  RDS       : $RdsHost / $RdsDb" -ForegroundColor Green

Set-Location $ProjectRoot

# --- Step 2: Build + Push images ---
Write-Step 2 "Build and push Docker images to ECR"
$buildArgs = @("-Region", $Region)
if ($SkipBuild) {
    $buildArgs += "-NoBuild"
}
& "$ScriptDir\push-images.ps1" @buildArgs
if ($LASTEXITCODE -ne 0) {
    exit 1
}

# --- Step 3: Wait for Kafka ECS service to be ready ---
# Kafka is deployed as a self-hosted ECS Fargate service (KRaft mode, single broker).
# It is NOT Amazon MSK — there is no external kafka-topics.sh call needed or possible:
#   • kafka:9092 is resolved only via ECS Service Connect inside the cluster VPC.
#   • All 7 required topics are auto-created by kafka-start.sh on broker first boot
#     via the KAFKA_CREATE_TOPICS environment variable:
#       urbanmove.vehicle.telemetry  (3 partitions, replication=1)
#       urbanmove.traffic.events     (3 partitions, replication=1)
#       urbanmove.alerts             (3 partitions, replication=1)
#       urbanmove.congestion         (3 partitions, replication=1)
#       _connect-configs             (1 partition,  cleanup.policy=compact)
#       _connect-offsets             (25 partitions, cleanup.policy=compact)
#       _connect-status              (5 partitions,  cleanup.policy=compact)
# This step simply confirms the Kafka service stabilises before other services start.
Write-Step 3 "Wait for Kafka ECS service to be ready (topics auto-created by broker)"

$kafkaSvcName = "${NamePrefix}-kafka"
$kafkaStable  = Wait-EcsService -Cluster $EcsCluster -Service $kafkaSvcName -TimeoutSec 300
if (-not $kafkaStable) {
    Write-Host "  WARNING: Kafka service did not stabilize — downstream services may fail to start." -ForegroundColor Yellow
    Write-Host "  Check logs: aws logs tail /urbanmove/$($NamePrefix -replace '.*-','')/kafka --follow" -ForegroundColor Gray
} else {
    Write-Host "  Kafka service is stable. Topics will have been created by the broker startup script." -ForegroundColor Green

    # Give the broker 10 extra seconds after stabilisation so the KRaft controller
    # completes its epoch transition before Kafka Connect tries to use it.
    Write-Host "  Waiting 10s for KRaft controller epoch transition..." -ForegroundColor Gray
    Start-Sleep -Seconds 10
}

# --- Step 4: RDS schema note ---
# The API container runs api/init_db.sql automatically on every startup via
# _init_db_with_retry() in main.py (CREATE TABLE IF NOT EXISTS — fully idempotent).
# No separate psql step is required. This step retrieves the DB password for use
# in Step 6 (connector registration fallback) and prints a manual-run hint.
Write-Step 4 "Retrieve DB credentials (schema auto-initialised by API on startup)"

$DbPassword = ""
try {
    $secretVal  = aws secretsmanager get-secret-value --secret-id $DbSecretArn --query SecretString --output text
    $DbPassword = ($secretVal | ConvertFrom-Json).password
    Write-Host "  DB credentials retrieved from Secrets Manager OK" -ForegroundColor Green
} catch {
    Write-Host "  WARNING: Could not retrieve DB password from Secrets Manager" -ForegroundColor Yellow
}

# Manual schema init (only needed if API fails to start before schema exists):
$SqlFile = "$ProjectRoot\api\init_db.sql"
if (Test-Path $SqlFile) {
    Write-Host "  Manual init (if needed): psql -h $RdsHost -U $RdsUser -d $RdsDb -f api\init_db.sql" -ForegroundColor Gray
}
Write-Host "  Schema will be initialised automatically by the API container on first startup." -ForegroundColor Gray

# --- Step 5: Wait for all ECS services to stabilize ---
# NOTE: kafka is already waited in Step 3. The remaining services are listed in
# dependency order. flink-tm is last because it connects to flink-jm after startup.
Write-Step 5 "Wait for remaining ECS services to stabilize"

$ServicesToWait = @(
    "kafka-connect",   # depends on kafka
    "alerts-processor",# depends on kafka + redis
    "api",             # depends on rds + redis
    "simulator",       # depends on kafka
    "flink-jm",        # depends on kafka
    "flink-tm"         # depends on flink-jm (connects via Service Connect)
)
$AllStable = $true

foreach ($svc in $ServicesToWait) {
    $svcName = "${NamePrefix}-${svc}"
    $stable = Wait-EcsService -Cluster $EcsCluster -Service $svcName -TimeoutSec 300
    if (-not $stable) {
        $AllStable = $false
    }
}

if (-not $AllStable) {
    Write-Host ""
    Write-Host "WARNING: Some services did not stabilize - continuing anyway" -ForegroundColor Yellow
}

# --- Step 6: Verify Kafka Connect connectors ---
# The kafka-connect container's docker-entrypoint.sh auto-registers all 3 JDBC Sink
# connectors on startup (with retry). This step verifies they are RUNNING and acts
# as a fallback manual registration path if the entrypoint registration failed.
#
# Connectors auto-registered by entrypoint:
#   jdbc-sink-vehicle-events  — urbanmove.vehicle.telemetry → vehicle_events
#   jdbc-sink-alerts          — urbanmove.alerts            → alerts
#   jdbc-sink-congestion      — urbanmove.traffic.events    → congestion_snapshots
#                               (NOT urbanmove.congestion which is Flink's output topic)
Write-Step 6 "Verify Kafka Connect connectors (auto-registered by entrypoint)"

$connectTaskArns = (aws ecs list-tasks `
    --cluster $EcsCluster `
    --service-name "${NamePrefix}-kafka-connect" `
    --desired-status RUNNING `
    --query "taskArns[0]" `
    --output text 2>&1).Trim()

if ($connectTaskArns -eq "None" -or $connectTaskArns -eq "" -or $LASTEXITCODE -ne 0) {
    Write-Host "  WARNING: No running kafka-connect tasks found." -ForegroundColor Yellow
    Write-Host "  Run this step manually once kafka-connect is healthy." -ForegroundColor Yellow
} else {
    $taskDetail = aws ecs describe-tasks `
        --cluster $EcsCluster `
        --tasks $connectTaskArns | ConvertFrom-Json

    $ConnectIp = $taskDetail.tasks[0].attachments[0].details |
        Where-Object { $_.name -eq "privateIPv4Address" } |
        Select-Object -ExpandProperty value

    $ConnectUrl = "http://${ConnectIp}:8083"
    Write-Host "  Kafka Connect URL: $ConnectUrl" -ForegroundColor Gray

    $deadline     = (Get-Date).AddSeconds(120)
    $connectReady = $false
    while ((Get-Date) -lt $deadline) {
        try {
            $resp = Invoke-WebRequest -Uri "$ConnectUrl/connectors" -TimeoutSec 5 -ErrorAction Stop
            if ($resp.StatusCode -eq 200) {
                $connectReady = $true
                break
            }
        } catch { <# not ready yet #> }
        Write-Host "    Waiting for Connect REST API..." -ForegroundColor Gray
        Start-Sleep -Seconds 10
    }

    if (-not $connectReady) {
        Write-Host "  WARNING: Connect API not ready. Connectors may still be starting." -ForegroundColor Yellow
    } else {
        # Check status of each expected connector
        $ExpectedConnectors = @("jdbc-sink-vehicle-events", "jdbc-sink-alerts", "jdbc-sink-congestion")
        foreach ($cn in $ExpectedConnectors) {
            try {
                $status = Invoke-RestMethod -Uri "$ConnectUrl/connectors/$cn/status" -ErrorAction Stop
                $state  = $status.connector.state
                $color  = if ($state -eq "RUNNING") { "Green" } else { "Yellow" }
                Write-Host "  [$state] $cn" -ForegroundColor $color
            } catch {
                # Connector not yet registered — the entrypoint may still be in its 90s
                # coordinator-election wait. Register it now as a fallback.
                Write-Host "  [MISSING] $cn — attempting manual registration as fallback..." -ForegroundColor Yellow
                $cfPath = "$ProjectRoot\config\kafka-connect\connectors\$cn.json"
                if (Test-Path $cfPath) {
                    $body = Get-Content $cfPath -Raw
                    # Substitute ${POSTGRES_PASSWORD} placeholder with the actual secret value
                    if ($DbPassword) {
                        $body = $body -replace '\$\{POSTGRES_PASSWORD\}', $DbPassword
                    }
                    try {
                        $reg = Invoke-RestMethod -Uri "$ConnectUrl/connectors" -Method POST `
                                -ContentType "application/json" -Body $body -ErrorAction Stop
                        Write-Host "    Registered: $($reg.name)" -ForegroundColor Green
                    } catch {
                        Write-Host "    WARNING: Fallback registration failed: $_" -ForegroundColor Yellow
                    }
                } else {
                    Write-Host "    WARNING: Connector config file not found: $cfPath" -ForegroundColor Yellow
                }
            }
        }
    }
}

# --- Step 7: Verify Flink SQL job is RUNNING ---
# The flink-jm container's flink-entrypoint.sh automatically:
#   1. Starts the JobManager
#   2. Waits for the TaskManager to register
#   3. Submits /opt/flink/sql/segment_aggregation.sql via sql-client.sh
# No manual ECS Exec submission is needed or safe (it would cause a duplicate submission).
# This step verifies the job reached RUNNING state via the Flink REST API.
Write-Step 7 "Verify Flink SQL job is RUNNING (auto-submitted by entrypoint)"

$flinkTaskArns = (aws ecs list-tasks `
    --cluster $EcsCluster `
    --service-name "${NamePrefix}-flink-jm" `
    --desired-status RUNNING `
    --query "taskArns[0]" `
    --output text 2>&1).Trim()

if ($flinkTaskArns -eq "None" -or $flinkTaskArns -eq "" -or $LASTEXITCODE -ne 0) {
    Write-Host "  WARNING: No running flink-jm tasks." -ForegroundColor Yellow
} else {
    $flinkTask = aws ecs describe-tasks --cluster $EcsCluster --tasks $flinkTaskArns | ConvertFrom-Json
    $FlinkIp   = $flinkTask.tasks[0].attachments[0].details |
                   Where-Object { $_.name -eq "privateIPv4Address" } |
                   Select-Object -ExpandProperty value
    $FlinkUrl  = "http://${FlinkIp}:8081"
    Write-Host "  Flink JM REST API: $FlinkUrl" -ForegroundColor Gray

    # Wait for the JM REST API to be up
    $deadline  = (Get-Date).AddSeconds(180)
    $flinkUp   = $false
    while ((Get-Date) -lt $deadline) {
        try {
            $ov = Invoke-RestMethod -Uri "$FlinkUrl/overview" -TimeoutSec 5 -ErrorAction Stop
            $flinkUp = $true
            Write-Host "  Flink JM ready — slots: $($ov.slots-available)/$($ov.slots-total)" -ForegroundColor Green
            break
        } catch { <# not ready yet #> }
        Write-Host "    Waiting for Flink JM REST API..." -ForegroundColor Gray
        Start-Sleep -Seconds 10
    }

    if ($flinkUp) {
        # Poll for a RUNNING job (entrypoint submits ~30-120s after JM REST is ready)
        $jobDeadline = (Get-Date).AddSeconds(180)
        $jobRunning  = $false
        while ((Get-Date) -lt $jobDeadline) {
            try {
                $jobs    = Invoke-RestMethod -Uri "$FlinkUrl/jobs" -TimeoutSec 5 -ErrorAction Stop
                $running = $jobs.jobs | Where-Object { $_.status -eq "RUNNING" }
                if ($running) {
                    Write-Host "  [RUNNING] Flink job: $($running[0].id)" -ForegroundColor Green
                    $jobRunning = $true
                    break
                }
            } catch { <# ignore #> }
            Write-Host "    Waiting for Flink job to reach RUNNING state..." -ForegroundColor Gray
            Start-Sleep -Seconds 15
        }
        if (-not $jobRunning) {
            Write-Host "  WARNING: No Flink job in RUNNING state after 3 minutes." -ForegroundColor Yellow
            Write-Host "  Check JM logs: aws logs tail /urbanmove/prod/ecs/flink-jm --follow" -ForegroundColor Gray
        }
    } else {
        Write-Host "  WARNING: Flink JM REST API did not respond. Check ECS logs." -ForegroundColor Yellow
    }
}

# --- Step 8: API smoke test ---
Write-Step 8 "API smoke test"

$ApiBase = "http://$AlbDns"
Write-Host "  API base: $ApiBase" -ForegroundColor Gray

$SmokeEndpoints = @(
    @{ Path = "/health";         Expect = 200 },
    @{ Path = "/stats/overview"; Expect = 200 },
    @{ Path = "/fleet/live";     Expect = 200 },
    @{ Path = "/alerts/recent";  Expect = 200 }
)

$deadline  = (Get-Date).AddSeconds(180)
$apiReady  = $false
while ((Get-Date) -lt $deadline) {
    try {
        $r = Invoke-WebRequest -Uri "$ApiBase/health" -TimeoutSec 5 -ErrorAction Stop
        if ($r.StatusCode -eq 200) {
            $apiReady = $true
            break
        }
    } catch {
        # not ready
    }
    Write-Host "    Waiting for API to be available..." -ForegroundColor Gray
    Start-Sleep -Seconds 15
}

if (-not $apiReady) {
    Write-Host "  WARNING: API not responding after 3 minutes" -ForegroundColor Yellow
} else {
    foreach ($ep in $SmokeEndpoints) {
        try {
            $r      = Invoke-WebRequest -Uri "$ApiBase$($ep.Path)" -TimeoutSec 10 -ErrorAction Stop
            $status = if ($r.StatusCode -eq $ep.Expect) { "PASS" } else { "FAIL" }
            $color  = if ($status -eq "PASS") { "Green" } else { "Red" }
            Write-Host "  [$status] $($ep.Path) -> $($r.StatusCode)" -ForegroundColor $color
        } catch {
            Write-Host "  [FAIL] $($ep.Path) -> Exception: $_" -ForegroundColor Red
        }
    }
}

# --- Deployment summary ---
Write-Host ""
Write-Host "============================================================" -ForegroundColor Green
Write-Host "  DEPLOYMENT COMPLETE" -ForegroundColor Green
Write-Host "============================================================" -ForegroundColor Green
Write-Host "  API         : http://$AlbDns" -ForegroundColor Cyan
Write-Host "  Dashboard   : https://${Region}.console.aws.amazon.com/cloudwatch/home?region=${Region}#dashboards:name=${NamePrefix}-overview" -ForegroundColor Cyan
Write-Host "  ECS Cluster : https://${Region}.console.aws.amazon.com/ecs/v2/clusters/${EcsCluster}/services" -ForegroundColor Cyan
Write-Host ""
Write-Host "Run .\aws\scripts\validate-aws.ps1 to run full validation suite." -ForegroundColor Yellow
