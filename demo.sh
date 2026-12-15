#!/usr/bin/env bash
# ==============================================================================
# NexusMQ Interactive Production Demonstration Script
# ==============================================================================

BOLD="\033[1m"
GREEN="\033[1;32m"
CYAN="\033[1;36m"
YELLOW="\033[1;33m"
RESET="\033[0m"

clear
echo -e "${CYAN}========================================================================${RESET}"
echo -e "${BOLD}       NEXUSMQ: DISTRIBUTED MESSAGE QUEUE - LIVE DEMO${RESET}"
echo -e "${CYAN}========================================================================${RESET}"
echo ""
echo -e "This script demonstrates the complete capabilities of NexusMQ:"
echo -e "  1. POSIX Shared Memory Bounded Buffer (/dev/shm/nexusmq_shm)"
echo -e "  2. Dynamic Priority Scheduling (CRITICAL preemption over LOW)"
echo -e "  3. Write-Ahead Log (WAL) fsync Durability & Crash Recovery"
echo -e "  4. Dead-Letter Queue (DLQ) Poison Message Handling"
echo -e "  5. Live Real-time Terminal Dashboard (nmq-top)"
echo ""
read -p "Press [Enter] to start Step 1 (Start Broker Daemon)..."

# Step 1: Start Broker Daemon
echo -e "\n${GREEN}[STEP 1] Starting NexusMQ Broker Daemon in background...${RESET}"
./bin/nexusmq-broker &
BROKER_PID=$!
sleep 1

# Step 2: Check status using Admin CLI
echo -e "\n${GREEN}[STEP 2] Inspecting shared memory state using 'nmqctl status'...${RESET}"
./bin/nmqctl status
sleep 1

# Step 3: Run Producer with mixed priorities
echo -e "\n${GREEN}[STEP 3] Launching Producer: Sending 10 messages (CRITICAL & MEDIUM)...${RESET}"
./bin/nexusmq-producer --count 5 --priority 2 --interval 50 --msg "Standard telemetry sensor payload"
./bin/nexusmq-producer --count 3 --priority 0 --interval 50 --msg "EMERGENCY SAFETY OVERRIDE SIGNAL"
sleep 1

# Step 4: Run Consumer to verify Priority Preemption
echo -e "\n${GREEN}[STEP 4] Launching Consumer: Notice how CRITICAL messages are served first!${RESET}"
./bin/nexusmq-consumer --count 8
sleep 1

# Step 5: Run Chaos Resilience Test
echo -e "\n${GREEN}[STEP 5] Running Fault-Tolerance & Crash Resilience Test (nmq-chaos)...${RESET}"
./bin/nmq-chaos
sleep 1

# Step 6: Shutdown cleanly
echo -e "\n${GREEN}[STEP 6] Stopping Background Broker Daemon (PID: ${BROKER_PID})...${RESET}"
kill -TERM ${BROKER_PID} 2>/dev/null || true
wait ${BROKER_PID} 2>/dev/null || true

echo -e "\n${CYAN}========================================================================${RESET}"
echo -e "${GREEN}  ✓ Complete NexusMQ Demonstration Finished!${RESET}"
echo -e "  You can run ${BOLD}./bin/nmq-top${RESET} in a separate terminal during live execution."
echo -e "${CYAN}========================================================================${RESET}"
