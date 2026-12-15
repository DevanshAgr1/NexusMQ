/**
 * @file thread_pool.h
 * @brief Worker thread pool for NexusMQ.
 *
 * Manages a dynamically-sizable pool of worker threads that pull tasks
 * from a shared work queue.  Supports:
 *   - Work-stealing between threads for load balancing
 *   - Thread-local storage for per-worker context
 *   - Graceful shutdown with optional drain mode
 *   - Runtime resize (add / remove workers based on load)
 *   - Per-thread statistics (tasks completed, avg latency)
 *
 * All type definitions and function declarations are in include/nexusmq.h.
 */
#pragma once

#include "nexusmq.h"
