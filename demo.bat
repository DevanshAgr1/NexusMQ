@echo off
setlocal enabledelayedexpansion
title NexusMQ Windows 11 Full Demo

cd /d "%~dp0"

echo =====================================================================
echo           NexusMQ Windows 11 Native Architecture Demo
echo =====================================================================
echo.

if not exist "bin\nexusmq-broker.exe" (
    echo [1/6] Binaries not found, building project now...
    call build.bat
    if %ERRORLEVEL% neq 0 (
        echo [ERROR] Build failed! Exiting demo.
        pause
        exit /b 1
    )
) else (
    echo [1/6] Pre-compiled binaries detected in bin\
)

echo.
echo [2/6] Running Core Validation Test Suites...
echo ---------------------------------------------------------------------
bin\test_protocol.exe
if %ERRORLEVEL% neq 0 ( echo [FAIL] Protocol test failed & pause & exit /b 1 )

bin\test_ring_buffer.exe
if %ERRORLEVEL% neq 0 ( echo [FAIL] Ring buffer test failed & pause & exit /b 1 )

bin\test_integration.exe
if %ERRORLEVEL% neq 0 ( echo [FAIL] Integration test failed & pause & exit /b 1 )

bin\nmq-chaos.exe
if %ERRORLEVEL% neq 0 ( echo [FAIL] Chaos test failed & pause & exit /b 1 )
echo [PASS] All test suites passed with 0 errors!
echo.

echo [3/6] Starting NexusMQ Broker Daemon in Background...
echo ---------------------------------------------------------------------
taskkill /F /IM nexusmq-broker.exe >nul 2>nul
start /B "" "bin\nexusmq-broker.exe" --port 7654 > "broker_demo.log" 2>&1
timeout /t 2 /nobreak >nul

echo Broker started! Checking broker status via nmqctl.exe...
bin\nmqctl.exe status
echo.

echo [4/6] Testing High-Speed TCP Networking (Producer -^> Broker -^> Consumer)...
echo ---------------------------------------------------------------------
echo Publishing 5 messages to topic 'sensor/telemetry' via TCP...
bin\nexusmq-producer.exe --mode tcp --host 127.0.0.1 --port 7654 --topic sensor/telemetry --count 5 --interval 10
echo.
echo Consuming 5 messages from topic 'sensor/telemetry' via TCP...
bin\nexusmq-consumer.exe --mode tcp --host 127.0.0.1 --port 7654 --count 5 --no-wait
echo.

echo [5/6] Testing Windows Shared Memory Zero-Copy Channel (Local\nexusmq_shm)...
echo ---------------------------------------------------------------------
echo Publishing 5 messages directly into Windows Named File Mapping...
bin\nexusmq-producer.exe --mode shm --topic direct/shm --count 5 --interval 10
echo.
echo Consuming 5 messages directly from Windows Named File Mapping...
bin\nexusmq-consumer.exe --mode shm --count 5 --no-wait
echo.

echo [6/6] Inspecting Final Broker Metrics & Cleaning Up...
echo ---------------------------------------------------------------------
bin\nmqctl.exe status

echo Stopping background broker...
taskkill /F /IM nexusmq-broker.exe >nul 2>nul
echo.
echo =====================================================================
echo   [SUCCESS] NexusMQ Windows 11 Native Architecture Demo Complete!
echo =====================================================================
echo.
pause
endlocal
