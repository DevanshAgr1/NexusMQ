#!/usr/bin/env bash
# Real SIGKILL (kill -9) WAL crash-recovery verification for Linux.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

BROKER="./bin/nexusmq-broker"
PRODUCER="./bin/nexusmq-producer"
CONSUMER="./bin/nexusmq-consumer"
CTL="./bin/nmqctl"

if [ ! -x "$BROKER" ]; then
    echo "Binaries not found. Building first..."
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

echo "[1/5] Starting broker..."
"$BROKER" > /tmp/nmq_crash_test.log 2>&1 &
BROKER_PID=$!
sleep 1

echo "[2/5] Publishing 10 messages over TCP and consuming 3..."
"$PRODUCER" --mode tcp --host 127.0.0.1 --port 7654 --topic crash/test --count 10 --interval 5 > /dev/null
"$CONSUMER" --mode tcp --host 127.0.0.1 --port 7654 --count 3 --no-wait > /dev/null

echo "[3/5] Sending SIGKILL (kill -9) to broker PID $BROKER_PID..."
kill -9 "$BROKER_PID"
wait "$BROKER_PID" 2>/dev/null || true
unset BROKER_PID

echo "[4/5] Restarting broker and checking recovered unconsumed count (expect 7)..."
"$BROKER" >> /tmp/nmq_crash_test.log 2>&1 &
BROKER_PID=$!
sleep 1

RECOVERED=$("$CTL" json | python3 -c "import sys, json; print(json.load(sys.stdin)['shm']['count'])")
echo "  -> Recovered queue depth: $RECOVERED"
if [ "$RECOVERED" -ne 7 ]; then
    echo "FAIL: expected 7 unconsumed messages after kill -9, got $RECOVERED"
    exit 1
fi

echo "[5/5] Consuming remaining 7 messages, restarting, and verifying 0 remain..."
"$CONSUMER" --mode tcp --host 127.0.0.1 --port 7654 --count 7 --no-wait > /dev/null
kill -9 "$BROKER_PID"
wait "$BROKER_PID" 2>/dev/null || true
unset BROKER_PID

"$BROKER" >> /tmp/nmq_crash_test.log 2>&1 &
BROKER_PID=$!
sleep 1

AFTER_DRAIN=$("$CTL" json | python3 -c "import sys, json; print(json.load(sys.stdin)['shm']['count'])")
echo "  -> Queue depth after full consume + restart: $AFTER_DRAIN"
if [ "$AFTER_DRAIN" -ne 0 ]; then
    echo "FAIL: expected 0 messages after consuming all and restarting, got $AFTER_DRAIN"
    exit 1
fi

echo "PASS: Real SIGKILL (kill -9) WAL recovery + dequeue compaction verified (10 -> 3 consumed -> kill -9 -> 7 recovered -> 7 consumed -> 0)."
