@echo off
setlocal enabledelayedexpansion
title NexusMQ Windows 11 Build Engine

cd /d "%~dp0"

echo ===================================================
echo   NexusMQ - Windows 11 Native Build Engine
echo ===================================================

where gcc >nul 2>nul
if %ERRORLEVEL% neq 0 (
    echo [ERROR] GCC is not found in your PATH.
    echo Please make sure MinGW / MSYS2 / GCC is installed and added to PATH.
    pause
    exit /b 1
)

where python >nul 2>nul
if %ERRORLEVEL% equ 0 (
    python build.py %*
    goto :end
)

echo [WARN] Python not found in PATH, running direct compilation...
if not exist "bin" mkdir bin
if not exist "data\wal" mkdir data\wal
if not exist "data\dlq" mkdir data\dlq

set CFLAGS=-Wall -Wextra -O2 -Iinclude -D_WIN32_WINNT=0x0600
set LDFLAGS=-lws2_32 -lmswsock

echo Compiling nexusmq-broker.exe...
gcc %CFLAGS% src\broker\main.c src\core\ring_buffer.c src\core\shared_memory.c src\core\wal.c src\core\dlq.c src\network\server.c src\network\connection.c src\network\protocol.c src\network\topic_manager.c src\network\cluster.c src\utils\logging.c %LDFLAGS% -o bin\nexusmq-broker.exe

echo Compiling nexusmq-producer.exe...
gcc %CFLAGS% src\client\producer.c src\client\client.c src\core\ring_buffer.c src\core\shared_memory.c src\network\protocol.c src\network\connection.c src\utils\logging.c %LDFLAGS% -o bin\nexusmq-producer.exe

echo Compiling nexusmq-consumer.exe...
gcc %CFLAGS% src\client\consumer.c src\client\client.c src\core\ring_buffer.c src\core\shared_memory.c src\network\protocol.c src\network\connection.c src\utils\logging.c %LDFLAGS% -o bin\nexusmq-consumer.exe

echo Compiling nmqctl.exe...
gcc %CFLAGS% src\cli\nmqctl.c src\core\ring_buffer.c src\core\shared_memory.c src\core\wal.c src\core\dlq.c src\utils\logging.c %LDFLAGS% -o bin\nmqctl.exe

echo Compiling nmq-top.exe...
gcc %CFLAGS% src\monitor\top.c src\core\ring_buffer.c src\core\shared_memory.c src\utils\logging.c %LDFLAGS% -o bin\nmq-top.exe

echo Compiling nmq-chaos.exe...
gcc %CFLAGS% tests\chaos_test.c src\core\wal.c src\core\ring_buffer.c src\utils\logging.c %LDFLAGS% -o bin\nmq-chaos.exe

echo Compiling test_protocol.exe...
gcc %CFLAGS% tests\test_protocol.c src\network\protocol.c src\utils\logging.c %LDFLAGS% -o bin\test_protocol.exe

echo Compiling test_ring_buffer.exe...
gcc %CFLAGS% tests\test_ring_buffer.c src\core\ring_buffer.c src\utils\logging.c %LDFLAGS% -o bin\test_ring_buffer.exe

echo Compiling test_integration.exe...
gcc %CFLAGS% tests\test_integration.c src\core\ring_buffer.c src\core\shared_memory.c src\utils\logging.c %LDFLAGS% -o bin\test_integration.exe

echo [SUCCESS] Direct compilation completed!

:end
endlocal
