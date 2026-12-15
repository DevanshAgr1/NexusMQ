/**
 * NexusMQ - Timer Wheel for Timeouts and Scheduling
 *
 * Hierarchical timer wheel with millisecond resolution and
 * callback-based expiry notification. Uses timerfd on Linux
 * for efficient kernel-driven ticking.
 *
 * Copyright (c) 2024 NexusMQ Contributors
 * Licensed under the MIT License.
 */

#pragma once

#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>

#ifdef __cplusplus
extern "C" {
#endif

/* ─── Types ──────────────────────────────────────────────────────────────── */

typedef struct TimerWheel TimerWheel;

/** Opaque handle returned when adding a timer. */
typedef uint64_t TimerHandle;

/** Invalid handle sentinel. */
#define TIMER_HANDLE_INVALID  0

/**
 * Callback invoked when a timer expires.
 *
 * @param handle     The timer handle that expired.
 * @param user_data  Opaque pointer passed at timer_add() time.
 */
typedef void (*timer_callback_fn)(TimerHandle handle, void *user_data);

/* ─── API ────────────────────────────────────────────────────────────────── */

/**
 * Create a new timer wheel.
 *
 * @param tick_ms        Tick interval in milliseconds (resolution).
 *                       Typical value: 1 (1 ms) or 10 (10 ms).
 * @param wheel_size     Number of slots in the wheel. Must be power of 2.
 *                       Typical value: 1024 or 4096.
 * @return  Timer wheel handle, or NULL on failure.
 */
TimerWheel *timer_create_wheel(uint32_t tick_ms, uint32_t wheel_size);

/**
 * Add a one-shot timer.
 *
 * @param tw         Timer wheel.
 * @param delay_ms   Delay in milliseconds before the timer fires.
 * @param callback   Function to call when the timer expires.
 * @param user_data  Opaque pointer passed to callback.
 * @return  Timer handle (> 0), or TIMER_HANDLE_INVALID on failure.
 */
TimerHandle timer_add(TimerWheel *tw, uint64_t delay_ms,
                      timer_callback_fn callback, void *user_data);

/**
 * Add a repeating timer.
 *
 * @param tw          Timer wheel.
 * @param interval_ms Interval in milliseconds between firings.
 * @param callback    Function to call each time the timer fires.
 * @param user_data   Opaque pointer passed to callback.
 * @return  Timer handle (> 0), or TIMER_HANDLE_INVALID on failure.
 */
TimerHandle timer_add_periodic(TimerWheel *tw, uint64_t interval_ms,
                               timer_callback_fn callback, void *user_data);

/**
 * Cancel a pending timer.
 *
 * @param tw      Timer wheel.
 * @param handle  Handle returned by timer_add() or timer_add_periodic().
 * @return  0 on success, -1 if the handle was not found (already fired
 *          or invalid).
 */
int timer_cancel(TimerWheel *tw, TimerHandle handle);

/**
 * Advance the timer wheel by one tick, firing all expired timers.
 *
 * Call this from your event loop at the configured tick interval,
 * or use timer_run() for a self-driven loop.
 *
 * @param tw  Timer wheel.
 * @return  Number of timers that fired during this tick.
 */
int timer_tick(TimerWheel *tw);

/**
 * Process all ticks that have elapsed since the last call.
 *
 * Uses clock_gettime(CLOCK_MONOTONIC) to determine how many
 * ticks are due and fires them. Suitable for event loops that
 * do not guarantee exact tick timing.
 *
 * @param tw  Timer wheel.
 * @return  Total number of timers that fired.
 */
int timer_process(TimerWheel *tw);

/**
 * Get the file descriptor for the internal timerfd (Linux only).
 *
 * This fd becomes readable when a tick is due. Add it to your
 * epoll/poll set for integration with an event loop.
 *
 * @param tw  Timer wheel.
 * @return  File descriptor, or -1 if timerfd is not available.
 */
int timer_get_fd(const TimerWheel *tw);

/**
 * Get the number of active (pending) timers.
 */
size_t timer_pending_count(const TimerWheel *tw);

/**
 * Destroy the timer wheel and free all resources.
 *
 * Pending timers are silently cancelled (callbacks are NOT invoked).
 */
void timer_destroy(TimerWheel *tw);

#ifdef __cplusplus
}
#endif
