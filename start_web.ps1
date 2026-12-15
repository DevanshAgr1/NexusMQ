<#
.SYNOPSIS
    Launches the NexusMQ Windows 11 Web Dashboard
#>
param(
    [int]$Port = 8080
)

Set-Location $PSScriptRoot

Write-Host "===================================================" -ForegroundColor Cyan
Write-Host "  NexusMQ - Windows 11 Web Management Console      " -ForegroundColor Cyan
Write-Host "===================================================" -ForegroundColor Cyan

$pythonCheck = Get-Command python -ErrorAction SilentlyContinue
if (-not $pythonCheck) {
    Write-Error "Python 3 is required to run the Web Management Console. Please install Python and ensure it is in PATH."
    exit 1
}

Write-Host "Starting NexusMQ Management Server on http://localhost:$Port..." -ForegroundColor Green
Start-Process "http://localhost:$Port"
& python web\server.py $Port
