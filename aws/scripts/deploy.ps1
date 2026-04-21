# ============================================================
#  deploy.ps1 - Full UrbanMove AWS Deployment Automation
#
#  Steps:
#    1.  terraform init / plan / apply
#    2.  Build + push Docker images to ECR
#    3.  Create Kafka topics on MSK
#    4.  Initialize RDS schema (run 01_init.sql)
#    5.  Wait for ECS services to stabilize
#    6.  Register Kafka Connect connectors
#    7.  Submit Flink SQL job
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

$AlbDns      = $tf.alb_dns_name.value
$EcsCluster  = $tf.ecs_cluster_name.value
$MskBrokers  = $tf.msk_bootstrap_brokers_plaintext.value
$RdsHost     = $tf.rds_host.value
$RdsDb       = $tf.rds_db_name.value
$RdsUser     = $tf.rds_username.value
$DbSecretArn = $tf.db_secret_arn.value
$NamePrefix  = $EcsCluster -replace "-cluster$", ""

Write-Host "  ALB      : http://$AlbDns" -ForegroundColor Green
Write-Host "  Cluster  : $EcsCluster" -ForegroundColor Green
Write-Host "  MSK      : $MskBrokers" -ForegroundColor Green
Write-Host "  RDS      : $RdsHost / $RdsDb" -ForegroundColor Green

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

# --- Step 3: Create Kafka topics on MSK ---
Write-Step 3 "Create Kafka topics on MSK"

$Topics = @(
    @{ Name = "urbanmove.vehicle.telemetry";        Partitions = 6;  Replication = 2 },
    @{ Name = "urbanmove.traffic.congestion";       Partitions = 3;  Replication = 2 },
    @{ Name = "urbanmove.alerts";                   Partitions = 3;  Replication = 2 },
    @{ Name = "urbanmove.flink.segment_aggregates"; Partitions = 3;  Replication = 2 },
    @{ Name = "_connect-configs";                   Partitions = 1;  Replication = 2 },
    @{ Name = "_connect-offsets";                   Partitions = 25; Replication = 2 },
    @{ Name = "_connect-status";                    Partitions = 5;  Replication = 2 }
)

$kafkaTopics = Get-Command "kafka-topics.sh" -ErrorAction SilentlyContinue
if (-not $kafkaTopics) {
    Write-Host "  kafka-topics.sh not found locally - topics must be created from within the VPC." -ForegroundColor Yellow
    Write-Host "  Use the AWS console or a bastion host with Kafka client tools." -ForegroundColor Yellow
    Write-Host "  Topics to create:" -ForegroundColor Yellow
    foreach ($t in $Topics) {
        Write-Host "    $($t.Name)  partitions=$($t.Partitions)  replication=$($t.Replication)" -ForegroundColor Gray
    }
} else {
    foreach ($topic in $Topics) {
        Write-Host "  Creating topic: $($topic.Name)" -ForegroundColor Gray

        $existingTopics = kafka-topics.sh --bootstrap-server $MskBrokers --list 2>&1
        $alreadyExists  = $existingTopics | Select-String -Pattern "^$([regex]::Escape($topic.Name))$"

        if ($alreadyExists) {
            Write-Host "    Already exists, skipping" -ForegroundColor Gray
        } else {
            kafka-topics.sh `
                --bootstrap-server $MskBrokers `
                --create `
                --topic $topic.Name `
                --partitions $topic.Partitions `
                --replication-factor $topic.Replication `
                --if-not-exists

            if ($LASTEXITCODE -eq 0) {
                Write-Host "    Created OK" -ForegroundColor Green
            } else {
                Write-Host "    WARNING: topic creation returned non-zero (may already exist)" -ForegroundColor Yellow
            }
        }
    }
}

# --- Step 4: Initialize RDS schema ---
Write-Step 4 "Initialize RDS PostgreSQL schema"

$DbPassword = ""
try {
    $secretVal  = aws secretsmanager get-secret-value --secret-id $DbSecretArn --query SecretString --output text
    $DbPassword = ($secretVal | ConvertFrom-Json).password
} catch {
    Write-Host "  WARNING: Could not retrieve DB password from Secrets Manager" -ForegroundColor Yellow
}

$SqlFile = "$ProjectRoot\init\postgres\01_init.sql"

if ($psqlFound -and $DbPassword -and (Test-Path $SqlFile)) {
    $env:PGPASSWORD = $DbPassword
    Write-Host "  Running $SqlFile against $RdsHost..." -ForegroundColor Gray
    psql -h $RdsHost -U $RdsUser -d $RdsDb -f $SqlFile
    if ($LASTEXITCODE -ne 0) {
        Write-Host "  WARNING: psql returned non-zero (schema may already exist)" -ForegroundColor Yellow
    } else {
        Write-Host "  Schema initialized OK" -ForegroundColor Green
    }
    Remove-Item Env:\PGPASSWORD -ErrorAction SilentlyContinue
} else {
    Write-Host "  SKIPPED: psql=$(if($psqlFound){'found'}else{'missing'})  sqlfile=$(if(Test-Path $SqlFile){'found'}else{'missing'})  password=$(if($DbPassword){'retrieved'}else{'missing'})" -ForegroundColor Yellow
    Write-Host "  Run manually: psql -h $RdsHost -U $RdsUser -d $RdsDb -f init\postgres\01_init.sql" -ForegroundColor Gray
}

# --- Step 5: Wait for ECS services to stabilize ---
Write-Step 5 "Wait for ECS services to stabilize"

$ServicesToWait = @("api", "simulator", "alerts-processor", "kafka-connect", "flink-jm", "flink-tm")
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

# --- Step 6: Register Kafka Connect connectors ---
Write-Step 6 "Register Kafka Connect connectors"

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
        } catch {
            # not ready yet
        }
        Write-Host "    Waiting for Connect REST API..." -ForegroundColor Gray
        Start-Sleep -Seconds 10
    }

    if (-not $connectReady) {
        Write-Host "  WARNING: Connect API not ready. Register connectors manually." -ForegroundColor Yellow
    } else {
        $ConnectorFiles = Get-ChildItem "$ProjectRoot\config\kafka-connect\connectors\*.json"
        foreach ($cf in $ConnectorFiles) {
            Write-Host "  Registering $($cf.Name) ..." -ForegroundColor Gray
            $body = Get-Content $cf.FullName -Raw

            # Inject RDS password from Secrets Manager
            if ($DbPassword) {
                $body = $body -replace "VanakamUrban@666", $DbPassword
            }

            try {
                $resp = Invoke-RestMethod -Uri "$ConnectUrl/connectors" `
                    -Method POST `
                    -ContentType "application/json" `
                    -Body $body `
                    -ErrorAction Stop

                if ($resp.name) {
                    Write-Host "    Registered: $($resp.name)" -ForegroundColor Green
                } else {
                    Write-Host "    WARNING: Could not register $($cf.Name)" -ForegroundColor Yellow
                }
            } catch {
                Write-Host "    WARNING: Failed to register $($cf.Name): $_" -ForegroundColor Yellow
            }
        }
    }
}

# --- Step 7: Submit Flink SQL job ---
Write-Step 7 "Submit Flink SQL job"

$flinkTaskArns = (aws ecs list-tasks `
    --cluster $EcsCluster `
    --service-name "${NamePrefix}-flink-jm" `
    --desired-status RUNNING `
    --query "taskArns[0]" `
    --output text 2>&1).Trim()

if ($flinkTaskArns -eq "None" -or $flinkTaskArns -eq "" -or $LASTEXITCODE -ne 0) {
    Write-Host "  WARNING: No running flink-jm tasks. Skipping Flink job submission." -ForegroundColor Yellow
} else {
    Write-Host "  Submitting Flink SQL job via ECS Exec..." -ForegroundColor Gray

    aws ecs execute-command `
        --cluster $EcsCluster `
        --task $flinkTaskArns `
        --container flink-jm `
        --interactive `
        --command "/opt/flink/bin/sql-client.sh -f /opt/flink/jobs/segment_aggregation.sql"

    if ($LASTEXITCODE -eq 0) {
        Write-Host "  Flink job submitted OK" -ForegroundColor Green
    } else {
        Write-Host "  WARNING: Flink job submission may have failed. Check ECS Exec output." -ForegroundColor Yellow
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
