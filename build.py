#!/usr/bin/env python3
"""
NexusMQ Automated Cross-Platform Builder for Windows 11 & Linux.
Builds all 9 binaries and test suites with GCC and handles dependencies cleanly.
"""

import os
import sys
import shutil
import subprocess

PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))
os.chdir(PROJECT_DIR)

BIN_DIR = "bin"
OBJ_DIR = "build"

IS_WIN = sys.platform.startswith('win')
EXE = ".exe" if IS_WIN else ""

CC = os.environ.get("CC", "gcc")
CFLAGS = [
    "-std=c11", "-Wall", "-Wextra", "-O2",
    "-Iinclude",
    "-Isrc",
    "-Isrc/core",
    "-Isrc/network",
    "-Isrc/utils",
    "-Isrc/client",
    "-Isrc/monitor",
]

if not IS_WIN:
    CFLAGS.append("-D_GNU_SOURCE")
    LDFLAGS = ["-pthread", "-lrt"]
else:
    LDFLAGS = ["-lws2_32"]

# Source groups
CORE_SRCS = [
    "src/core/ring_buffer.c",
    "src/core/shared_memory.c",
    "src/core/sync_primitives.c",
    "src/core/thread_pool.c",
    "src/core/priority_scheduler.c",
    "src/core/wal.c",
    "src/core/dlq.c",
]

NET_SRCS = [
    "src/network/server.c",
    "src/network/protocol.c",
    "src/network/connection.c",
    "src/network/topic_manager.c",
    "src/network/cluster.c",
    "src/network/auth.c",
]

UTIL_SRCS = [
    "src/utils/hash_table.c",
    "src/utils/logging.c",
    "src/utils/timer.c",
    "src/broker/config.c",
]

MON_SRCS = [
    "src/monitor/metrics.c",
]

CLIENT_SRCS = [
    "src/client/client.c",
]

COMMON_ALL = CORE_SRCS + NET_SRCS + UTIL_SRCS + MON_SRCS + CLIENT_SRCS

TARGET_DEFS = {
    f"nexusmq-broker{EXE}": COMMON_ALL + ["src/broker/broker_main.c"],
    f"nexusmq-producer{EXE}": [
        "src/client/producer.c",
        "src/client/client.c",
        "src/core/ring_buffer.c",
        "src/core/shared_memory.c",
        "src/core/sync_primitives.c",
        "src/core/wal.c",
        "src/network/protocol.c"
    ],
    f"nexusmq-consumer{EXE}": [
        "src/client/consumer.c",
        "src/client/client.c",
        "src/core/ring_buffer.c",
        "src/core/shared_memory.c",
        "src/core/sync_primitives.c",
        "src/core/wal.c",
        "src/network/protocol.c"
    ],
    f"nmqctl{EXE}": [
        "src/cli/nmqctl.c",
        "src/core/ring_buffer.c",
        "src/core/shared_memory.c",
        "src/core/sync_primitives.c",
        "src/core/wal.c",
        "src/core/dlq.c"
    ],
    f"nmq-top{EXE}": [
        "src/monitor/top.c",
        "src/core/ring_buffer.c",
        "src/core/shared_memory.c",
        "src/core/sync_primitives.c",
        "src/core/wal.c"
    ],
    f"nmq-chaos{EXE}": [
        "tests/chaos_test.c",
        "src/core/ring_buffer.c",
        "src/core/shared_memory.c",
        "src/core/sync_primitives.c",
        "src/core/wal.c"
    ],
    f"test_ring_buffer{EXE}": [
        "tests/test_ring_buffer.c",
        "src/core/ring_buffer.c",
        "src/core/sync_primitives.c",
        "src/core/wal.c"
    ],
    f"test_protocol{EXE}": [
        "tests/test_protocol.c",
        "src/network/protocol.c",
        "src/core/ring_buffer.c",
        "src/core/sync_primitives.c",
        "src/core/wal.c"
    ],
    f"test_integration{EXE}": [
        "tests/test_integration.c",
        "src/core/ring_buffer.c",
        "src/core/shared_memory.c",
        "src/core/sync_primitives.c",
        "src/core/wal.c"
    ],
}

def clean():
    print("Cleaning build artifacts...")
    for d in [OBJ_DIR, BIN_DIR]:
        if os.path.exists(d):
            shutil.rmtree(d, ignore_errors=True)
    for f in ["nexusmq_wal.log", "nexusmq_checkpoint.dat", "nexusmq_dlq.dat"]:
        p = os.path.join(PROJECT_DIR, f)
        if os.path.exists(p):
            try:
                os.remove(p)
            except Exception:
                pass
    if os.path.exists(os.path.join(PROJECT_DIR, "nmq_chaos_wal")):
        shutil.rmtree(os.path.join(PROJECT_DIR, "nmq_chaos_wal"), ignore_errors=True)
    print("✓ Clean completed.")

def compile_obj(src_rel):
    obj_rel = os.path.splitext(src_rel)[0] + ".o"
    obj_path = os.path.join(OBJ_DIR, obj_rel)
    src_path = src_rel
    os.makedirs(os.path.dirname(obj_path), exist_ok=True)

    if os.path.exists(obj_path) and os.path.getmtime(obj_path) >= os.path.getmtime(src_path):
        return obj_path

    cmd = [CC] + CFLAGS + ["-c", src_rel, "-o", obj_path]
    res = subprocess.run(cmd)
    if res.returncode != 0:
        print(f"[!] Compilation failed for {src_rel}")
        sys.exit(1)
    return obj_path

def build_target(target_name, src_list):
    os.makedirs(BIN_DIR, exist_ok=True)
    out_path = os.path.join(BIN_DIR, target_name)
    objs = [compile_obj(s) for s in src_list]

    cmd = [CC] + objs + ["-o", out_path] + LDFLAGS
    res = subprocess.run(cmd)
    if res.returncode != 0:
        print(f"[!] Linking failed for {target_name}")
        sys.exit(1)
    print(f"  ✓ Built: bin/{target_name}")

def build_all():
    print("==========================================================")
    print(f"  Compiling NexusMQ Engine on {'Windows 11' if IS_WIN else 'Linux'}...")
    print("==========================================================")
    os.makedirs(OBJ_DIR, exist_ok=True)
    os.makedirs(BIN_DIR, exist_ok=True)

    for target_name, src_list in TARGET_DEFS.items():
        build_target(target_name, src_list)

    print("\n==========================================================")
    print(f"  ✓ NexusMQ build completed successfully on {'Windows 11' if IS_WIN else 'Linux'}!")
    print(f"  Binaries located in bin/:")
    for t in TARGET_DEFS.keys():
        print(f"    - bin/{t}")
    print("==========================================================\n")

def run_tests():
    build_all()
    print("\n>>> RUNNING NEXUSMQ AUTOMATED TEST SUITE <<<\n")
    tests = [
        f"test_ring_buffer{EXE}",
        f"test_protocol{EXE}",
        f"test_integration{EXE}",
        f"nmq-chaos{EXE}",
    ]
    all_ok = True
    for t in tests:
        test_path = os.path.join(BIN_DIR, t)
        print(f"\n--- Running {t} ---")
        res = subprocess.run([test_path], cwd=PROJECT_DIR)
        if res.returncode != 0:
            print(f"[!] Test {t} FAILED with exit code {res.returncode}")
            all_ok = False
        else:
            print(f"✓ {t} passed.")

    if all_ok:
        print("\n==========================================================")
        print("  🎉 ALL TEST SUITES PASSED 100% SUCCESSFULLY ON WINDOWS 11!")
        print("==========================================================")
    else:
        print("\n[!] Some tests failed.")
        sys.exit(1)

if __name__ == "__main__":
    if len(sys.argv) > 1:
        arg = sys.argv[1].lower()
        if arg in ["clean"]:
            clean()
        elif arg in ["test", "check"]:
            run_tests()
        elif arg in ["help", "--help"]:
            print("Usage: python build.py [clean|test]")
        else:
            build_all()
    else:
        build_all()
