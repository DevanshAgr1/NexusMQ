/**
 * @file shared_memory.h
 * @brief POSIX shared memory management for NexusMQ.
 *
 * Wraps shm_open / mmap / munmap / shm_unlink into a convenient API
 * that tracks each segment's file descriptor, mapped address, size,
 * and ownership.  Supports both anonymous shared-memory objects (backed
 * by tmpfs on Linux) and memory-mapped regular files for persistence.
 *
 * All type definitions and function declarations are in include/nexusmq.h.
 */
#pragma once

#include "nexusmq.h"
