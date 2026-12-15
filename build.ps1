<#
.SYNOPSIS
    NexusMQ Windows 11 PowerShell Build Script
.DESCRIPTION
    Builds NexusMQ message broker, clients, CLI tools, and test suites natively for Windows 11.
#>
param(
    [string]$Target = "all"
)

$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

Write-Host "===================================================" -ForegroundColor Cyan
Write-Host "  NexusMQ - Windows 11 Native PowerShell Builder  " -ForegroundColor Cyan
Write-Host "===================================================" -ForegroundColor Cyan

# Check for GCC
$gccCheck = Get-Command gcc -ErrorAction SilentlyContinue
if (-not $gccCheck) {
    Write-Error "GCC is not found in your PATH. Please install MinGW-w64 or MSYS2 and ensure gcc.exe is available."
    exit 1
}

# Check for Python
$pythonCheck = Get-Command python -ErrorAction SilentlyContinue
if ($pythonCheck) {
    Write-Host "[INFO] Python detected: $($pythonCheck.Source). Using build.py engine..." -ForegroundColor Green
    & python build.py $Target
    exit $LASTEXITCODE
}

Write-Host "[INFO] Python not found; falling back to direct GCC compilation..." -ForegroundColor Yellow

$dirs = @("bin", "data\wal", "data\dlq")
foreach ($dir in $dirs) {
    if (-not (Test-Path $dir)) {
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
    }
}

$cflags = @("-Wall", "-Wextra", "-O2", "-Iinclude", "-D_WIN32_WINNT=0x0600")
$ldflags = @("-lws2_32", "-lmswsock")

function Compile-Target($sources, $output) {
    Write-Host "  Compiling $output..." -ForegroundColor White
    $args = $cflags + $sources + $ldflags + @("-o", $output)
    & gcc @args
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Failed to compile $output"
        exit 1
    }
}

Compile-Target @("src\broker\main.c", "src\core\ring_buffer.c", "src\core\shared_memory.c", "src\core\wal.c", "src\core\dlq.c", "src\network\server.c", "src\network\connection.c", "src\network\protocol.c", "src\network\topic_manager.c", "src\network\cluster.c", "src\utils\logging.c") "bin\nexusmq-broker.exe"
Compile-Target @("src\client\producer.c", "src\client\client.c", "src\core\ring_buffer.c", "src\core\shared_memory.c", "src\network\protocol.c", "src\network\connection.c", "src\utils\logging.c") "bin\nexusmq-producer.exe"
Compile-Target @("src\client\consumer.c", "src\client\client.c", "src\core\ring_buffer.c", "src\core\shared_memory.c", "src\network\protocol.c", "src\network\connection.c", "src\utils\logging.c") "bin\nexusmq-consumer.exe"
Compile-Target @("src\cli\nmqctl.c", "src\core\ring_buffer.c", "src\core\shared_memory.c", "src\core\wal.c", "src\core\dlq.c", "src\utils\logging.c") "bin\nmqctl.exe"
Compile-Target @("src\monitor\top.c", "src\core\ring_buffer.c", "src\core\shared_memory.c", "src\utils\logging.c") "bin\nmq-top.exe"
Compile-Target @("tests\chaos_test.c", "src\core\wal.c", "src\core\ring_buffer.c", "src\utils\logging.c") "bin\nmq-chaos.exe"
Compile-Target @("tests\test_protocol.c", "src\network\protocol.c", "src\utils\logging.c") "bin\test_protocol.exe"
Compile-Target @("tests\test_ring_buffer.c", "src\core\ring_buffer.c", "src\utils\logging.c") "bin\test_ring_buffer.exe"
Compile-Target @("tests\test_integration.c", "src\core\ring_buffer.c", "src\core\shared_memory.c", "src\utils\logging.c") "bin\test_integration.exe"

Write-Host "`n[SUCCESS] All 9 Windows 11 executables compiled successfully in bin\`n" -ForegroundColor Green
