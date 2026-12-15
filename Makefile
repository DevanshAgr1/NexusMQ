# ==============================================================================
# Makefile for NexusMQ — C11 Network Message Broker & Wire Protocol Engine
# Targets: Ubuntu / Debian / WSL / Linux (x86_64, aarch64)
# ==============================================================================

CC      ?= gcc
CFLAGS  ?= -std=c11 -Wall -Wextra -O2 -D_GNU_SOURCE \
           -Iinclude -Isrc -Isrc/core -Isrc/network -Isrc/utils -Isrc/client -Isrc/monitor
LDFLAGS ?= -pthread -lrt

BIN_DIR := bin
OBJ_DIR := build

# Core and shared source files
CORE_SRCS := src/core/ring_buffer.c \
             src/core/shared_memory.c \
             src/core/sync_primitives.c \
             src/core/thread_pool.c \
             src/core/priority_scheduler.c \
             src/core/wal.c \
             src/core/dlq.c

NET_SRCS  := src/network/server.c \
             src/network/protocol.c \
             src/network/connection.c \
             src/network/topic_manager.c \
             src/network/cluster.c \
             src/network/auth.c

UTIL_SRCS := src/utils/hash_table.c \
             src/utils/logging.c \
             src/utils/timer.c \
             src/broker/config.c

MON_SRCS  := src/monitor/metrics.c

CLIENT_SRCS := src/client/client.c

ALL_OBJS := $(patsubst %.c,$(OBJ_DIR)/%.o,$(CORE_SRCS) $(NET_SRCS) $(UTIL_SRCS) $(MON_SRCS) $(CLIENT_SRCS))

# Binaries to produce
TARGETS := $(BIN_DIR)/nexusmq-broker \
           $(BIN_DIR)/nexusmq-producer \
           $(BIN_DIR)/nexusmq-consumer \
           $(BIN_DIR)/nmqctl \
           $(BIN_DIR)/nmq-top \
           $(BIN_DIR)/nmq-chaos \
           $(BIN_DIR)/test_ring_buffer \
           $(BIN_DIR)/test_protocol \
           $(BIN_DIR)/test_integration

.PHONY: all clean test help debug install

all: $(TARGETS)
	@echo ""
	@echo "=========================================================="
	@echo "  ✓ NexusMQ build completed successfully on Linux/Ubuntu!"
	@echo "  Binaries generated in $(BIN_DIR)/:"
	@echo "    - $(BIN_DIR)/nexusmq-broker   (Core Message Broker Daemon)"
	@echo "    - $(BIN_DIR)/nexusmq-producer (Interactive/Batch Producer)"
	@echo "    - $(BIN_DIR)/nexusmq-consumer (Message Consumer Process)"
	@echo "    - $(BIN_DIR)/nmqctl           (Admin CLI Control Tool)"
	@echo "    - $(BIN_DIR)/nmq-top          (Real-time Visual Dashboard)"
	@echo "    - $(BIN_DIR)/nmq-chaos        (Crash/Fault Resilience Test)"
	@echo "=========================================================="

debug: CFLAGS += -g -O0 -DDEBUG
debug: all

# Compilation pattern rule
$(OBJ_DIR)/%.o: %.c
	@mkdir -p $(dir $@)
	$(CC) $(CFLAGS) -c $< -o $@

# Executables
$(BIN_DIR)/nexusmq-broker: $(ALL_OBJS) $(OBJ_DIR)/src/broker/broker_main.o
	@mkdir -p $(BIN_DIR)
	$(CC) $^ -o $@ $(LDFLAGS)

$(BIN_DIR)/nexusmq-producer: $(OBJ_DIR)/src/client/producer.o \
                             $(OBJ_DIR)/src/client/client.o \
                             $(OBJ_DIR)/src/core/ring_buffer.o \
                             $(OBJ_DIR)/src/core/shared_memory.o \
                             $(OBJ_DIR)/src/core/sync_primitives.o \
                             $(OBJ_DIR)/src/core/wal.o \
                             $(OBJ_DIR)/src/network/protocol.o
	@mkdir -p $(BIN_DIR)
	$(CC) $^ -o $@ $(LDFLAGS)

$(BIN_DIR)/nexusmq-consumer: $(OBJ_DIR)/src/client/consumer.o \
                             $(OBJ_DIR)/src/client/client.o \
                             $(OBJ_DIR)/src/core/ring_buffer.o \
                             $(OBJ_DIR)/src/core/shared_memory.o \
                             $(OBJ_DIR)/src/core/sync_primitives.o \
                             $(OBJ_DIR)/src/core/wal.o \
                             $(OBJ_DIR)/src/network/protocol.o
	@mkdir -p $(BIN_DIR)
	$(CC) $^ -o $@ $(LDFLAGS)

$(BIN_DIR)/nmqctl: $(OBJ_DIR)/src/cli/nmqctl.o \
                   $(OBJ_DIR)/src/core/ring_buffer.o \
                   $(OBJ_DIR)/src/core/shared_memory.o \
                   $(OBJ_DIR)/src/core/sync_primitives.o \
                   $(OBJ_DIR)/src/core/wal.o \
                   $(OBJ_DIR)/src/core/dlq.o
	@mkdir -p $(BIN_DIR)
	$(CC) $^ -o $@ $(LDFLAGS)

$(BIN_DIR)/nmq-top: $(OBJ_DIR)/src/monitor/top.o \
                    $(OBJ_DIR)/src/core/ring_buffer.o \
                    $(OBJ_DIR)/src/core/shared_memory.o \
                    $(OBJ_DIR)/src/core/sync_primitives.o \
                    $(OBJ_DIR)/src/core/wal.o
	@mkdir -p $(BIN_DIR)
	$(CC) $^ -o $@ $(LDFLAGS)

$(BIN_DIR)/nmq-chaos: $(OBJ_DIR)/tests/chaos_test.o \
                      $(OBJ_DIR)/src/core/ring_buffer.o \
                      $(OBJ_DIR)/src/core/shared_memory.o \
                      $(OBJ_DIR)/src/core/sync_primitives.o \
                      $(OBJ_DIR)/src/core/wal.o
	@mkdir -p $(BIN_DIR)
	$(CC) $^ -o $@ $(LDFLAGS)

# Tests
$(BIN_DIR)/test_ring_buffer: $(OBJ_DIR)/tests/test_ring_buffer.o \
                             $(OBJ_DIR)/src/core/ring_buffer.o \
                             $(OBJ_DIR)/src/core/sync_primitives.o \
                             $(OBJ_DIR)/src/core/wal.o
	@mkdir -p $(BIN_DIR)
	$(CC) $^ -o $@ $(LDFLAGS)

$(BIN_DIR)/test_protocol: $(OBJ_DIR)/tests/test_protocol.o \
                          $(OBJ_DIR)/src/network/protocol.o \
                          $(OBJ_DIR)/src/core/ring_buffer.o \
                          $(OBJ_DIR)/src/core/sync_primitives.o \
                          $(OBJ_DIR)/src/core/wal.o
	@mkdir -p $(BIN_DIR)
	$(CC) $^ -o $@ $(LDFLAGS)

$(BIN_DIR)/test_integration: $(OBJ_DIR)/tests/test_integration.o \
                             $(OBJ_DIR)/src/core/ring_buffer.o \
                             $(OBJ_DIR)/src/core/shared_memory.o \
                             $(OBJ_DIR)/src/core/sync_primitives.o \
                             $(OBJ_DIR)/src/core/wal.o
	@mkdir -p $(BIN_DIR)
	$(CC) $^ -o $@ $(LDFLAGS)

test: all
	@echo "\n>>> RUNNING TEST SUITE <<<"
	@./$(BIN_DIR)/test_ring_buffer
	@./$(BIN_DIR)/test_protocol
	@./$(BIN_DIR)/test_integration
	@./$(BIN_DIR)/nmq-chaos
	@echo "\n✓ All test suites passed successfully!"

clean:
	rm -rf $(OBJ_DIR) $(BIN_DIR) nexusmq_wal.log nexusmq_checkpoint.dat nexusmq_dlq.dat /tmp/nexusmq.sock
	@echo "Cleaned build artifacts."

install: all
	install -m 755 $(BIN_DIR)/nexusmq-broker /usr/local/bin/
	install -m 755 $(BIN_DIR)/nexusmq-producer /usr/local/bin/
	install -m 755 $(BIN_DIR)/nexusmq-consumer /usr/local/bin/
	install -m 755 $(BIN_DIR)/nmqctl /usr/local/bin/
	install -m 755 $(BIN_DIR)/nmq-top /usr/local/bin/
	@echo "Installed binaries to /usr/local/bin/"

help:
	@echo "NexusMQ Build System:"
	@echo "  make              - Build all binaries and tools"
	@echo "  make test         - Run all unit, integration, and chaos tests"
	@echo "  make debug        - Build with GDB symbols & optimizations off"
	@echo "  make clean        - Remove compiled objects and test data"
	@echo "  make install      - Install to system binary paths (/usr/local/bin)"
