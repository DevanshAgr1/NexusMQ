#!/usr/bin/env bash
# Reproducible throughput benchmark (msgs/sec) for TCP and Shared Memory modes.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

COUNT="${1:-1000}"

if [ ! -x "./bin/nexusmq-broker" ]; then
    make all
fi

cleanup() {
    if [ -n "${BROKER_PID:-}" ] && kill -0 "$BROKER_PID" 2>/dev/null; then
        kill -9 "$BROKER_PID" 2>/dev/null || true
        wait "$BROKER_PID" 2>/dev/null || true
    fi
}
trap cleanup EXIT

rm -f nexusmq_wal.log nexusmq_checkpoint.dat nexusmq_dlq.dat
./bin/nexusmq-broker > /tmp/nmq_bench.log 2>&1 &
BROKER_PID=$!
sleep 1

echo "=== NexusMQ Throughput Benchmark ($COUNT messages) ==="

python3 - "$COUNT" <<'PY'
import subprocess, sys, time

count = int(sys.argv[1])

def bench(name, pub_cmd, sub_cmd):
    t0 = time.perf_counter()
    subprocess.run(pub_cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    t1 = time.perf_counter()
    subprocess.run(sub_cmd, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    t2 = time.perf_counter()
    pub_rate = count / (t1 - t0)
    sub_rate = count / (t2 - t1)
    print(f"{name:12s} | Publish: {pub_rate:9.1f} msgs/s ({t1-t0:.3f}s) | Consume: {sub_rate:9.1f} msgs/s ({t2-t1:.3f}s)")

bench(
    "SHM IPC",
    ["./bin/nexusmq-producer", "--mode", "shm", "--count", str(count), "--interval", "0"],
    ["./bin/nexusmq-consumer", "--mode", "shm", "--count", str(count), "--no-wait"],
)
bench(
    "TCP :7654",
    ["./bin/nexusmq-producer", "--mode", "tcp", "--host", "127.0.0.1", "--port", "7654", "--count", str(count), "--interval", "0"],
    ["./bin/nexusmq-consumer", "--mode", "tcp", "--host", "127.0.0.1", "--port", "7654", "--count", str(count), "--no-wait"],
)
PY
