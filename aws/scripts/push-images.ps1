# ============================================================
#  push-images.ps1 - Build all Docker images and push to ECR
#  Usage: .\aws\scripts\push-images.ps1 [-Region us-east-1] [-Tag latest]
# ============================================================
param(
    [string]$Region  = "us-east-1",
    [string]$Tag     = "latest",
    [switch]$NoBuild
)

$ErrorActionPreference = "Continue"
$ProjectRoot = Split-Path -Parent (Split-Path -Parent $PSScriptRoot)

Write-Host "============================================================" -ForegroundColor Cyan
Write-Host "  UrbanMove - ECR Image Push" -ForegroundColor Cyan
Write-Host "============================================================" -ForegroundColor Cyan

# --- Resolve AWS account & ECR registry ---
Write-Host ""
Write-Host "[1] Resolving AWS account ID..." -ForegroundColor Yellow
$AccountId = (aws sts get-caller-identity --query Account --output text 2>&1).Trim()
if ($LASTEXITCODE -ne 0) {
    Write-Host "ERROR: Failed to get AWS account. Is AWS CLI configured?" -ForegroundColor Red
    exit 1
}
Write-Host "  Account : $AccountId" -ForegroundColor Green
Write-Host "  Region  : $Region" -ForegroundColor Green

$Registry = "${AccountId}.dkr.ecr.${Region}.amazonaws.com"

# Determine name prefix from terraform.tfvars if available
$TfVarsFile  = "$ProjectRoot\aws\terraform\terraform.tfvars"
$Environment = "prod"
if (Test-Path $TfVarsFile) {
    $envLine = Select-String -Path $TfVarsFile -Pattern 'environment\s*=' | Select-Object -First 1
    if ($envLine) {
        $Environment = ($envLine.Line -replace '.*=\s*"?([^"#\s]+)"?.*', '$1').Trim()
    }
}
$NamePrefix = "urbanmove-${Environment}"
Write-Host "  Prefix  : $NamePrefix" -ForegroundColor Green
Write-Host "  Registry: $Registry" -ForegroundColor Green

# --- ECR login ---
Write-Host ""
Write-Host "[2] Authenticating Docker to ECR..." -ForegroundColor Yellow
# Write token to temp file without newline (PS5 pipe adds trailing newline that breaks docker login)
$TokenFile = "$env:TEMP\ecr-token-$(Get-Random).txt"
aws ecr get-login-password --region $Region | Out-File -FilePath $TokenFile -NoNewline -Encoding ASCII
$ecrToken = (Get-Content $TokenFile -Raw).Trim()
# Pass password via --password to avoid stdin newline issues; warning suppressed
docker login --username AWS --password $ecrToken $Registry | Out-Null
$loginCode = $LASTEXITCODE
Remove-Item $TokenFile -ErrorAction SilentlyContinue
if ($loginCode -ne 0) {
    Write-Host "ERROR: ECR login failed" -ForegroundColor Red
    exit 1
}
Write-Host "  ECR login successful" -ForegroundColor Green

# --- Service definitions ---
$Services = @(
    @{ Name = "simulator";        Context = "$ProjectRoot\simulator";        Dockerfile = "Dockerfile" },
    @{ Name = "alerts-processor"; Context = "$ProjectRoot\alerts-processor"; Dockerfile = "Dockerfile" },
    @{ Name = "api";              Context = "$ProjectRoot\api";              Dockerfile = "Dockerfile" },
    @{ Name = "kafka-connect";    Context = "$ProjectRoot\config\kafka-connect"; Dockerfile = "Dockerfile" },
    @{ Name = "flink";            Context = "$ProjectRoot\flink-jobs";       Dockerfile = "Dockerfile" }
)

$Results = @()

# --- Build + Push ---
Write-Host ""
Write-Host "[3] Building and pushing images..." -ForegroundColor Yellow

foreach ($svc in $Services) {
    $localImage  = "${NamePrefix}/$($svc.Name):${Tag}"
    $remoteImage = "${Registry}/${NamePrefix}/$($svc.Name):${Tag}"

    Write-Host ""
    Write-Host "  --- $($svc.Name) ---" -ForegroundColor Cyan

    if (-not $NoBuild) {
        if (-not (Test-Path $svc.Context)) {
            Write-Host "  WARNING: Context '$($svc.Context)' not found, skipping build" -ForegroundColor Yellow
            $Results += [PSCustomObject]@{ Service=$svc.Name; Built=$false; Pushed=$false; Error="context not found" }
            continue
        }

        $dockerfilePath = "$($svc.Context)\$($svc.Dockerfile)"
        if (-not (Test-Path $dockerfilePath)) {
            Write-Host "  WARNING: Dockerfile not found at '$dockerfilePath', skipping" -ForegroundColor Yellow
            $Results += [PSCustomObject]@{ Service=$svc.Name; Built=$false; Pushed=$false; Error="Dockerfile not found" }
            continue
        }

        Write-Host "    Building $localImage ..." -ForegroundColor Gray
        docker build -t $localImage -f $dockerfilePath $svc.Context
        if ($LASTEXITCODE -ne 0) {
            Write-Host "  FAILED: docker build for $($svc.Name)" -ForegroundColor Red
            $Results += [PSCustomObject]@{ Service=$svc.Name; Built=$false; Pushed=$false; Error="build failed" }
            continue
        }
        Write-Host "    Build OK" -ForegroundColor Green
    }

    # Tag for ECR
    Write-Host "    Tagging -> $remoteImage" -ForegroundColor Gray
    docker tag $localImage $remoteImage
    if ($LASTEXITCODE -ne 0) {
        Write-Host "  FAILED: docker tag for $($svc.Name)" -ForegroundColor Red
        $Results += [PSCustomObject]@{ Service=$svc.Name; Built=$true; Pushed=$false; Error="tag failed" }
        continue
    }

    # Push
    Write-Host "    Pushing $remoteImage ..." -ForegroundColor Gray
    docker push $remoteImage
    if ($LASTEXITCODE -ne 0) {
        Write-Host "  FAILED: docker push for $($svc.Name)" -ForegroundColor Red
        $Results += [PSCustomObject]@{ Service=$svc.Name; Built=$true; Pushed=$false; Error="push failed" }
        continue
    }

    Write-Host "    Pushed OK" -ForegroundColor Green
    $Results += [PSCustomObject]@{ Service=$svc.Name; Built=$true; Pushed=$true; Error="" }
}

# --- Summary ---
Write-Host ""
Write-Host "[4] Summary" -ForegroundColor Yellow
$passed = @($Results | Where-Object { $_.Pushed }).Count
$failed = @($Results | Where-Object { -not $_.Pushed }).Count

$Results | Format-Table -AutoSize

Write-Host "  Pushed : $passed / $($Results.Count)" -ForegroundColor $(if ($failed -eq 0) { "Green" } else { "Yellow" })
if ($failed -gt 0) {
    Write-Host "  Failed : $failed" -ForegroundColor Red
    Write-Host ""
    Write-Host "Some images failed to push. Check errors above." -ForegroundColor Red
    exit 1
}

Write-Host ""
Write-Host "All images pushed to ECR successfully!" -ForegroundColor Green
Write-Host "Registry: $Registry" -ForegroundColor Cyan
