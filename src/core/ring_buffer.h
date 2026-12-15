/**
 * @file ring_buffer.h
 * @brief Lock-free-style circular ring buffer in shared memory.
 *
 * The ring buffer is the heart of NexusMQ.  It is a fixed-size circular
 * array of Message_t slots that lives in POSIX shared memory, enabling
 * zero-copy message passing between producer and consumer processes.
 *
 * Concurrency model:
 *   - A PTHREAD_PROCESS_SHARED mutex serialises modifications to head/tail.
 *   - A pair of POSIX semaphores (empty_sem / filled_sem) lets producers
 *     block when the buffer is full and consumers block when it is empty,
 *     without busy-waiting.
 *   - Enqueue performs priority-aware insertion: CRITICAL messages are
 *     placed at the front of the buffer so they are dequeued first.
 *
 * All type definitions and function declarations live in the master header
 * (include/nexusmq.h).  This file exists for the implementation source
 * (ring_buffer.c) and for internal modules that want a narrow include.
 */
#pragma once

#include "nexusmq.h"
