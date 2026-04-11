# ============================================================
#  UrbanMove — Windows PowerShell Startup Script
#  Executes start.sh via Git Bash, WSL, or Docker bash
# ============================================================

$ErrorActionPreference = "Stop"
$ProjectRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ProjectRoot

Write-Host ""
Write-Host "  ╔══════════════════════════════════════════════════╗" -ForegroundColor Cyan
Write-Host "  ║       UrbanMove — Local Dev Environment         ║" -ForegroundColor Cyan
Write-Host "  ║   Kafka + Flink + Kafka Connect + PG + Redis    ║" -ForegroundColor Cyan
Write-Host "  ╚══════════════════════════════════════════════════╝" -ForegroundColor Cyan
Write-Host ""

# ── Find a bash executable ────────────────────────────────────────────────────
function Find-Bash {
    # 1. Git Bash (most common on Windows)
    $gitBash = "C:\Program Files\Git\bin\bash.exe"
    if (Test-Path $gitBash) { return $gitBash }

    # 2. Git Bash (32-bit install)
    $gitBash32 = 'C:\Program Files (x86)\Git\bin\bash.exe'
    if (Test-Path $gitBash32) { return $gitBash32 }

    # 3. WSL
    $wsl = Get-Command wsl -ErrorAction SilentlyContinue
    if ($wsl) { return "wsl" }

    # 4. bash on PATH (e.g. Cygwin, MSYS2)
    $bashOnPath = Get-Command bash -ErrorAction SilentlyContinue
    if ($bashOnPath) { return $bashOnPath.Source }

    return $null
}

# ── Pre-flight: Docker ────────────────────────────────────────────────────────
Write-Host "[0/2] Pre-flight checks..." -ForegroundColor Yellow

$docker = Get-Command docker -ErrorAction SilentlyContinue
if (-not $docker) {
    Write-Host "  ERROR: Docker not found. Install Docker Desktop from https://www.docker.com/products/docker-desktop" -ForegroundColor Red
    exit 1
}
Write-Host "  OK  Docker found: $(docker --version)" -ForegroundColor Green

# ── Pre-flight: bash ──────────────────────────────────────────────────────────
$bash = Find-Bash
if (-not $bash) {
    Write-Host ""
    Write-Host "  ERROR: No bash interpreter found." -ForegroundColor Red
    Write-Host "  Install one of:" -ForegroundColor Yellow
    Write-Host "    - Git for Windows  : https://git-scm.com/download/win" -ForegroundColor Yellow
    Write-Host "    - WSL              : wsl --install  (in PowerShell as Admin)" -ForegroundColor Yellow
    exit 1
}
Write-Host "  OK  Bash found: $bash" -ForegroundColor Green
Write-Host ""

# ── Create required directories ───────────────────────────────────────────────
Write-Host "[1/2] Creating local data directories..." -ForegroundColor Yellow
New-Item -ItemType Directory -Force -Path "$ProjectRoot\data\kafka-connect" | Out-Null
New-Item -ItemType Directory -Force -Path "$ProjectRoot\config\grafana\provisioning\dashboards" | Out-Null
New-Item -ItemType Directory -Force -Path "$ProjectRoot\flink-jobs" | Out-Null
Write-Host "  OK  Directories ready" -ForegroundColor Green
Write-Host ""

# ── Run start.sh ──────────────────────────────────────────────────────────────
Write-Host "[2/2] Launching start.sh..." -ForegroundColor Yellow
Write-Host ""

$startScript = "$ProjectRoot\scripts\start.sh"

# Normalise path for bash (convert Windows path to Unix-style for Git Bash)
$bashScript = $startScript -replace '\\', '/' -replace 'C:', '/c'

try {
    if ($bash -eq "wsl") {
        # WSL: convert Windows path to WSL mount path
        $wslScript = $startScript -replace '\\', '/' -replace 'C:', '/mnt/c'
        wsl bash "$wslScript"
    } else {
        & $bash --login -i "$bashScript"
    }

    if ($LASTEXITCODE -ne 0) {
        Write-Host ""
        Write-Host "  start.sh exited with code $LASTEXITCODE" -ForegroundColor Red
        Write-Host "  Run: docker compose logs  to investigate" -ForegroundColor Yellow
        exit $LASTEXITCODE
    }
} catch {
    Write-Host ""
    Write-Host "  Failed to run start.sh: $_" -ForegroundColor Red
    exit 1
}

# ── Final status ──────────────────────────────────────────────────────────────
Write-Host ""
Write-Host "  Service URLs:" -ForegroundColor Cyan
Write-Host "  ┌─────────────────────────────────────────────────────┐"
Write-Host "  │  Kafka UI         ->  http://localhost:8080          │"
Write-Host "  │  Flink Web UI     ->  http://localhost:8082          │"
Write-Host "  │  Kafka Connect    ->  http://localhost:8083          │"
Write-Host "  │  Schema Registry  ->  http://localhost:8081          │"
Write-Host "  │  Grafana          ->  http://localhost:3000          │"
Write-Host "  │  Prometheus       ->  http://localhost:9090          │"
Write-Host "  │  PostgreSQL       ->  localhost:5432                 │"
Write-Host "  │  Redis            ->  localhost:6379                 │"
Write-Host "  └─────────────────────────────────────────────────────┘"
Write-Host ""
Write-Host "  Useful commands:" -ForegroundColor Yellow
Write-Host "    docker compose ps                  -- service status"
Write-Host "    docker compose logs -f simulator   -- live event stream"
Write-Host "    docker compose down                -- stop all services"
Write-Host "    docker compose down -v             -- stop + wipe all data"
Write-Host ""
