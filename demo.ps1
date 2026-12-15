<#
.SYNOPSIS
    NexusMQ Windows 11 Native Architecture Demo
#>

Set-Location $PSScriptRoot

Write-Host "=====================================================================" -ForegroundColor Cyan
Write-Host "          NexusMQ Windows 11 Native Architecture Demo               " -ForegroundColor Cyan
Write-Host "=====================================================================" -ForegroundColor Cyan
Write-Host ""

if (-not (Test-Path "bin\nexusmq-broker.exe")) {
    Write-Host "[1/6] Binaries not found, building project now..." -ForegroundColor Yellow
    & .\build.ps1
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Build failed!"
        exit 1
    }
} else {
    Write-Host "[1/6] Pre-compiled binaries detected in bin\" -ForegroundColor Green
}

Write-Host "`n[2/6] Running Core Validation Test Suites..." -ForegroundColor Cyan
Write-Host "---------------------------------------------------------------------"
& bin\test_protocol.exe
if ($LASTEXITCODE -ne 0) { Write-Error "Protocol test failed"; exit 1 }

& bin\test_ring_buffer.exe
if ($LASTEXITCODE -ne 0) { Write-Error "Ring buffer test failed"; exit 1 }

& bin\test_integration.exe
if ($LASTEXITCODE -ne 0) { Write-Error "Integration test failed"; exit 1 }

& bin\nmq-chaos.exe
if ($LASTEXITCODE -ne 0) { Write-Error "Chaos test failed"; exit 1 }

Write-Host "`n[3/6] Starting NexusMQ Broker in Background..." -ForegroundColor Cyan
Write-Host "---------------------------------------------------------------------"
Stop-Process -Name "nexusmq-broker" -ErrorAction SilentlyContinue -Force
$brokerProc = Start-Process -FilePath "bin\nexusmq-broker.exe" -ArgumentList "--port 7654" -PassThru -WindowStyle Hidden
Start-Sleep -Seconds 2

Write-Host "Broker started (PID: $($brokerProc.Id)). Checking status with nmqctl..." -ForegroundColor Green
& bin\nmqctl.exe status

Write-Host "`n[4/6] Testing High-Speed TCP Networking..." -ForegroundColor Cyan
Write-Host "---------------------------------------------------------------------"
Write-Host "Publishing 5 messages via TCP..." -ForegroundColor Yellow
& bin\nexusmq-producer.exe --mode tcp --host 127.0.0.1 --port 7654 --topic sensor/telemetry --count 5 --interval 10
Write-Host "`nConsuming 5 messages via TCP..." -ForegroundColor Yellow
& bin\nexusmq-consumer.exe --mode tcp --host 127.0.0.1 --port 7654 --count 5 --no-wait

Write-Host "`n[5/6] Testing Windows Shared Memory Zero-Copy IPC..." -ForegroundColor Cyan
Write-Host "---------------------------------------------------------------------"
Write-Host "Publishing 5 messages to Local\nexusmq_shm..." -ForegroundColor Yellow
& bin\nexusmq-producer.exe --mode shm --topic direct/shm --count 5 --interval 10
Write-Host "`nConsuming 5 messages from Local\nexusmq_shm..." -ForegroundColor Yellow
& bin\nexusmq-consumer.exe --mode shm --count 5 --no-wait

Write-Host "`n[6/6] Inspecting Final Broker Metrics & Cleaning Up..." -ForegroundColor Cyan
Write-Host "---------------------------------------------------------------------"
& bin\nmqctl.exe status

Write-Host "`nStopping broker..." -ForegroundColor Yellow
Stop-Process -Id $brokerProc.Id -ErrorAction SilentlyContinue -Force

Write-Host "`n=====================================================================" -ForegroundColor Green
Write-Host "  [SUCCESS] NexusMQ Windows 11 Native Architecture Demo Complete!   " -ForegroundColor Green
Write-Host "=====================================================================" -ForegroundColor Green
