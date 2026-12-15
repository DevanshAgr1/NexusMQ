/**
 * @file priority_scheduler.h
 * @brief Multi-level priority queue scheduler for NexusMQ.
 *
 * Implements four priority levels (CRITICAL, HIGH, MEDIUM, LOW) each
 * with its own internal queue.  Features:
 *   - Aging: messages waiting longer than a configurable threshold are
 *     automatically promoted to the next-higher priority level to
 *     prevent starvation.
 *   - Round-robin dispatch within the same priority level.
 *   - Preemption: CRITICAL messages can jump ahead of in-flight work.
 *   - Per-level statistics for observability.
 *
 * All type definitions and function declarations are in include/nexusmq.h.
 */
#pragma once

#include "nexusmq.h"
