#!/usr/bin/env bash
# ==============================================================================
# NexusMQ Web Interface Launcher for Ubuntu
# ==============================================================================

set -e

PORT=${1:-8080}
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$PROJECT_DIR"

BOLD="\033[1m"
GREEN="\033[1;32m"
CYAN="\033[1;36m"
YELLOW="\033[1;33m"
RESET="\033[0m"

echo -e "${CYAN}========================================================================${RESET}"
echo -e "${BOLD}       NEXUSMQ: DISTRIBUTED NETWORK MESSAGE ENGINE (PROD)${RESET}"
echo -e "${CYAN}========================================================================${RESET}"

# 1. Free port if previously occupied
if command -v fuser >/dev/null 2>&1; then
    fuser -k "${PORT}/tcp" >/dev/null 2>&1 || true
fi

# 2. Compile if binaries are missing or updated
if [ ! -f "bin/nexusmq-broker" ] || [ ! -f "bin/nmqctl" ] || [ ! -f "bin/nexusmq-producer" ] || [ ! -f "bin/nexusmq-consumer" ]; then
    echo -e "${YELLOW}[!] NexusMQ binaries missing. Compiling with make...${RESET}"
    make -j$(nproc 2>/dev/null || echo 2)
    echo -e "${GREEN}[✓] Compilation complete!${RESET}\n"
fi

echo -e "${GREEN}[✓] Launching NexusMQ Web Server on Ubuntu:${RESET}"
echo -e "    • Local Web UI:    ${BOLD}${CYAN}http://localhost:${PORT}${RESET}"
echo -e "    • Network Web UI:  ${BOLD}${CYAN}http://$(hostname -I 2>/dev/null | awk '{print $1}'):${PORT}${RESET}"
echo -e "    • REST API Base:   ${CYAN}http://localhost:${PORT}/api/status${RESET}"
echo -e "    • Real-time SSE:   ${CYAN}http://localhost:${PORT}/api/events${RESET}"
echo -e ""
echo -e "${CYAN}========================================================================${RESET}"
echo -e "Press ${BOLD}Ctrl+C${RESET} in this terminal to stop the web server.\n"

# Run Python 3 server (it auto-manages the C broker daemon and traffic generator)
exec python3 web/server.py "${PORT}"
