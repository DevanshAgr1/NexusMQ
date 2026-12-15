#!/usr/bin/env bash
# ==============================================================================
# NexusMQ Automated Build Script for Ubuntu / Debian / WSL
# ==============================================================================
set -e

echo "=========================================================="
echo "  Checking dependencies for NexusMQ..."
echo "=========================================================="

# Check for GCC and Make
if ! command -v gcc &> /dev/null; then
    echo "[!] GCC not detected. Installing build-essential..."
    sudo apt-get update && sudo apt-get install -y build-essential
fi

if ! command -v make &> /dev/null; then
    echo "[!] Make not detected. Installing make..."
    sudo apt-get update && sudo apt-get install -y make
fi

echo "  ✓ GCC compiler version: $(gcc --version | head -n 1)"
echo "  ✓ Make version: $(make --version | head -n 1)"
echo ""

echo "=========================================================="
echo "  Compiling NexusMQ Engine & Utilities..."
echo "=========================================================="
make clean
make all -j$(nproc 2>/dev/null || echo 2)

echo ""
echo "=========================================================="
echo "  Running Automated Validation Test Suite..."
echo "=========================================================="
make test

echo ""
echo "=========================================================="
echo "  🎉 NexusMQ Built Successfully!"
echo "  To launch the broker daemon:    ./bin/nexusmq-broker"
echo "  To launch real-time dashboard:  ./bin/nmq-top"
echo "  To run interactive demo:        ./demo.sh"
echo "=========================================================="
