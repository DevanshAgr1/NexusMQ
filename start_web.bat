@echo off
setlocal
title NexusMQ Web Management Console

cd /d "%~dp0"

echo ===================================================
echo   NexusMQ - Windows 11 Web Management Console
echo ===================================================

where python >nul 2>nul
if %ERRORLEVEL% neq 0 (
    echo [ERROR] Python is not installed or not in PATH!
    echo Please install Python 3.8+ to run the web server.
    pause
    exit /b 1
)

echo Starting NexusMQ Management Server on http://localhost:8080...
start "" "http://localhost:8080"
python web\server.py 8080

endlocal
