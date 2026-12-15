# NexusMQ — C11 Message Broker & Binary Wire Protocol Engine

NexusMQ is a single-node message broker and binary wire protocol engine written in standard C11 for **Linux** (`epoll` / POSIX) and **Windows** (`WSAPoll` / Win32). It supports **TCP networking** (port `7654`) with a custom 22-byte binary frame format and **local shared-memory IPC** backed by an 8,192-slot bounded ring buffer.

---

## Architecture Overview

```
  TCP Clients (--mode tcp)                 Local SHM Clients (--mode shm)
           │                                             │
           ▼  127.0.0.1:7654 (NMQ v1 22B Frame)          │
  ┌─────────────────────────────────┐                    │
  │  TCP Gateway (server.c)         │                    │
  │  epoll (Linux) / WSAPoll (Win)  │                    │
  │  CRC32 check ──► fail ──► DLQ   │                    │
  └────────────────┬────────────────┘                    │
                   │                                     │
                   ▼                                     ▼
          ┌─────────────────┐                 ┌────────────────────┐
          │ WAL (wal.c)     │                 │ Shared Ring Buffer │
          │ ENQUEUE/DEQUEUE ├────────────────►│ (8,192 slots)      │
          │ fsync + compact │                 │ CRITICAL: front    │
          └─────────────────┘                 │ HIGH/MED/LOW: FIFO │
                                              └────────────────────┘
```

---

## Implemented Features

- **Custom Binary Wire Protocol (`src/network/protocol.c`):** 22-byte packed header (`0x4E4D51` magic, version `1`, message type, control flags, network-byte-order payload length and 64-bit sequence ID, and IEEE 802.3 CRC32).
- **Non-Blocking Event Loop (`src/network/server.c`, `include/win_epoll.h`):** Single-threaded `epoll` multiplexer on Linux (plus Unix domain socket `/tmp/nexusmq.sock`) and a `WSAPoll` compatibility wrapper on Windows (`0.0.0.0:7654`). Drains `EPOLLIN` before handling half-close (`EPOLLHUP`) disconnects.
- **Bounded Ring Buffer (`src/core/ring_buffer.c`):** 8,192-slot circular buffer in shared memory (`/nexusmq_shm` via `shm_open`/`mmap` on Linux; `Local\nexusmq_shm` via `CreateFileMappingA` on Windows).
  - `CRITICAL` (`0`) messages preempt non-critical messages while preserving **FIFO order** among `CRITICAL` messages.
  - `HIGH` (`1`), `MEDIUM` (`2`), and `LOW` (`3`) messages are queued in FIFO order.
- **Write-Ahead Log & Compaction (`src/core/wal.c`):** Appends `WAL_RECORD_ENQUEUE` and `WAL_RECORD_DEQUEUE` records with `fsync()` / `_commit()`. On broker restart, `wal_recover()` replays only unconsumed messages and `wal_compact()` rewrites the log to remove acknowledged entries.
- **Dead-Letter Queue (`src/core/dlq.c`):** Frames that fail CRC32 validation over TCP are rejected with `NACK` and quarantined in `nexusmq_dlq.dat`.
- **CLI & Local Web Console (`src/cli/nmqctl.c`, `web/server.py`):** Admin CLI (`status`, `stats`, `purge`, `dlq-list`, `dlq-purge`, `wal-info`, `json`) and a localhost-only (`127.0.0.1:8080`) web dashboard with live ring-buffer visualization, `PING`/`PONG` RTT probing, and `.pcap` export.

---

## Limitations / Roadmap

- **Experimental / Unconnected Modules:** The following files are scaffolded in the repository but are **not wired into** the live broker request or routing path:
  - `src/network/cluster.c` — multi-node discovery and leader election (NexusMQ runs as a single broker).
  - `src/network/auth.c` — ACL checks and token-bucket rate limiting.
  - `src/network/topic_manager.c` — topic-trie subscriber routing (topics are currently carried as metadata in a single shared ring buffer).
  - `src/core/priority_scheduler.c` — 4-queue aging scheduler (initialized/destroyed in `broker_main.c`, while live dispatch uses the shared-memory `RingBuffer`).
- **WAL Scope:** Only messages published and consumed over TCP (`--mode tcp`) pass through the broker and are logged to `nexusmq_wal.log`. Direct `--mode shm` clients write to and read from shared memory directly without WAL persistence.
- **Benchmarks:** Throughput and latency numbers are intentionally omitted until measured with a reproducible benchmark suite on target hardware.

---

## Prerequisites

- **Linux:** `gcc`, `make`, POSIX `pthread` and `librt` (`-pthread -lrt`), `bash` and `python3` (for `tests/test_crash_recovery.sh` and `web/server.py`).
- **Windows 11:** MinGW64 `gcc` in `PATH`, Python 3 (`build.py` / `web/server.py`).

---

## Build Instructions

### Linux
```bash
make all
```
Binaries are output to `bin/`. To clean build artifacts and logs:
```bash
make clean
```

### Windows 11
```powershell
.\build.ps1
```
*(Alternatively: `.\build.bat` or `python build.py`.)*

---

## Running Tests

### Unit & Integration Tests
```bash
# Linux (builds and runs test_ring_buffer, test_protocol, test_integration, nmq-chaos)
make test
```
Or run individually:
```bash
./bin/test_protocol
./bin/test_ring_buffer
./bin/test_integration
```
On Windows:
```powershell
.\bin\test_protocol.exe
.\bin\test_ring_buffer.exe
.\bin\test_integration.exe
```

### Real Crash-Recovery Test (`kill -9`, Linux)
Starts `nexusmq-broker`, publishes 10 messages over TCP, consumes 3, kills the broker with `SIGKILL` (`kill -9`), restarts, verifies 7 unconsumed messages are recovered, drains all 7, restarts again, and verifies 0 remain:
```bash
bash tests/test_crash_recovery.sh
```
*(Note: `tests/chaos_test.c` / `nmq-chaos` is a standalone in-process WAL write/read smoke test; `tests/test_crash_recovery.sh` performs the real multi-process `kill -9` test.)*

### Throughput Benchmark (Linux)
Measures publish and consume throughput (`msgs/sec`) for both Shared Memory IPC and TCP (`127.0.0.1:7654`):
```bash
bash tests/benchmark.sh 1000
```

---

## Quick Usage

Start the broker:
```bash
./bin/nexusmq-broker        # Linux
.\bin\nexusmq-broker.exe    # Windows
```

Publish & consume over TCP (`127.0.0.1:7654`):
```bash
./bin/nexusmq-producer --mode tcp --host 127.0.0.1 --port 7654 --topic sensor/temp --priority 2 --count 5
./bin/nexusmq-consumer --mode tcp --host 127.0.0.1 --port 7654 --count 5 --no-wait
```

Publish & consume over local Shared Memory:
```bash
./bin/nexusmq-producer --mode shm --topic local/ipc --count 5
./bin/nexusmq-consumer --mode shm --count 5 --no-wait
```

Inspect broker state with `nmqctl`:
```bash
./bin/nmqctl status
./bin/nmqctl stats
./bin/nmqctl wal-info
./bin/nmqctl dlq-list
```

Start the localhost web console (`http://127.0.0.1:8080`):
```bash
python3 web/server.py 8080   # Linux
.\start_web.ps1              # Windows
```

---

## Repository Layout

```
NexusMQ/
├── include/          # Public headers (nexusmq.h, win_compat.h, win_epoll.h)
├── src/
│   ├── broker/       # Broker entry point (broker_main.c) and config parser
│   ├── cli/          # Admin CLI (nmqctl.c)
│   ├── client/       # Client library, producer, and consumer CLIs
│   ├── core/         # Ring buffer, shared memory, WAL, DLQ, sync, thread pool
│   ├── monitor/      # Metrics and terminal monitor (nmq-top)
│   ├── network/      # Binary wire protocol, epoll/WSAPoll server, experimental modules
│   └── utils/        # Hash table, logger, timer
├── tests/            # Unit tests, integration test, and kill -9 crash recovery script
├── web/              # Localhost web console (server.py + static UI)
├── Makefile          # Linux build & test targets
└── build.ps1 / .py   # Windows build scripts
```
