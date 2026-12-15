/**
 * NexusMQ - Timer Wheel Implementation
 *
 * A hierarchical timer wheel is a data structure for managing large numbers
 * of timers efficiently. Each slot in the wheel represents one tick interval.
 * Timers are placed in the slot corresponding to their expiration time
 * (modulo the wheel size). On each tick, the current slot is advanced and
 * all timers in that slot are checked / fired.
 *
 * This implementation uses timerfd_create(2) on Linux for kernel-driven
 * tick notification, allowing seamless integration with epoll-based event
 * loops.
 *
 * Copyright (c) 2024 NexusMQ Contributors
 * Licensed under the MIT License.
 */

#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "timer.h"

#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <errno.h>
#include <assert.h>

#ifdef __linux__
#include <sys/timerfd.h>
#endif

/* ─── Internal Timer Entry ───────────────────────────────────────────────── */

typedef struct TimerEntry {
    TimerHandle         handle;
    timer_callback_fn   callback;
    void               *user_data;
    uint64_t            expiry_tick;    /* Absolute tick number at which to fire */
    uint64_t            interval_ticks; /* 0 = one-shot, >0 = periodic */
    bool                cancelled;
    struct TimerEntry  *next;           /* Linked list in each slot */
} TimerEntry;

/* ─── Timer Wheel Structure ──────────────────────────────────────────────── */

struct TimerWheel {
    TimerEntry **slots;         /* Array of linked-list heads */
    uint32_t     wheel_size;    /* Number of slots (power of 2) */
    uint32_t     mask;          /* wheel_size - 1 */
    uint32_t     tick_ms;       /* Milliseconds per tick */
    uint64_t     current_tick;  /* Monotonically increasing tick counter */
    uint64_t     next_handle;   /* Handle counter (starts at 1) */
    size_t       pending;       /* Number of active timers */
    int          timerfd;       /* timerfd file descriptor (-1 if unavailable) */

    /* For timer_process(): tracks last wall-clock time */
    struct timespec last_time;
    bool            last_time_set;
};

/* ─── Helpers ────────────────────────────────────────────────────────────── */

static inline uint32_t next_pow2_32(uint32_t v)
{
    if (v == 0) return 1;
    v--;
    v |= v >> 1;
    v |= v >> 2;
    v |= v >> 4;
    v |= v >> 8;
    v |= v >> 16;
    return v + 1;
}

static inline uint64_t timespec_to_ms(const struct timespec *ts)
{
    return (uint64_t)ts->tv_sec * 1000 + (uint64_t)ts->tv_nsec / 1000000;
}

/* ─── Creation / Destruction ─────────────────────────────────────────────── */

TimerWheel *timer_create_wheel(uint32_t tick_ms, uint32_t wheel_size)
{
    if (tick_ms == 0) tick_ms = 1;
    wheel_size = next_pow2_32(wheel_size > 0 ? wheel_size : 1024);

    TimerWheel *tw = calloc(1, sizeof(TimerWheel));
    if (!tw) return NULL;

    tw->slots = calloc(wheel_size, sizeof(TimerEntry *));
    if (!tw->slots) {
        free(tw);
        return NULL;
    }

    tw->wheel_size   = wheel_size;
    tw->mask         = wheel_size - 1;
    tw->tick_ms      = tick_ms;
    tw->current_tick = 0;
    tw->next_handle  = 1;
    tw->pending      = 0;
    tw->timerfd      = -1;
    tw->last_time_set = false;

    /* Set up timerfd for kernel-driven ticks (Linux only) */
#ifdef __linux__
    tw->timerfd = timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
    if (tw->timerfd >= 0) {
        struct itimerspec its = {
            .it_interval = {
                .tv_sec  = tick_ms / 1000,
                .tv_nsec = (tick_ms % 1000) * 1000000L
            },
            .it_value = {
                .tv_sec  = tick_ms / 1000,
                .tv_nsec = (tick_ms % 1000) * 1000000L
            }
        };
        timerfd_settime(tw->timerfd, 0, &its, NULL);
    }
#endif

    return tw;
}

void timer_destroy(TimerWheel *tw)
{
    if (!tw) return;

    /* Free all timer entries */
    for (uint32_t i = 0; i < tw->wheel_size; i++) {
        TimerEntry *e = tw->slots[i];
        while (e) {
            TimerEntry *next = e->next;
            free(e);
            e = next;
        }
    }

#ifdef __linux__
    if (tw->timerfd >= 0)
        close(tw->timerfd);
#endif

    free(tw->slots);
    free(tw);
}

/* ─── Add / Cancel ───────────────────────────────────────────────────────── */

static TimerHandle add_timer_internal(TimerWheel *tw, uint64_t delay_ms,
                                      uint64_t interval_ms,
                                      timer_callback_fn callback,
                                      void *user_data)
{
    assert(tw != NULL);
    assert(callback != NULL);

    TimerEntry *entry = malloc(sizeof(TimerEntry));
    if (!entry) return TIMER_HANDLE_INVALID;

    uint64_t delay_ticks    = (delay_ms + tw->tick_ms - 1) / tw->tick_ms;
    uint64_t interval_ticks = interval_ms > 0
                                ? (interval_ms + tw->tick_ms - 1) / tw->tick_ms
                                : 0;

    if (delay_ticks == 0) delay_ticks = 1;

    entry->handle         = tw->next_handle++;
    entry->callback       = callback;
    entry->user_data      = user_data;
    entry->expiry_tick    = tw->current_tick + delay_ticks;
    entry->interval_ticks = interval_ticks;
    entry->cancelled      = false;

    /* Place in the appropriate slot */
    uint32_t slot = entry->expiry_tick & tw->mask;
    entry->next = tw->slots[slot];
    tw->slots[slot] = entry;
    tw->pending++;

    return entry->handle;
}

TimerHandle timer_add(TimerWheel *tw, uint64_t delay_ms,
                      timer_callback_fn callback, void *user_data)
{
    return add_timer_internal(tw, delay_ms, 0, callback, user_data);
}

TimerHandle timer_add_periodic(TimerWheel *tw, uint64_t interval_ms,
                               timer_callback_fn callback, void *user_data)
{
    return add_timer_internal(tw, interval_ms, interval_ms, callback, user_data);
}

int timer_cancel(TimerWheel *tw, TimerHandle handle)
{
    assert(tw != NULL);
    if (handle == TIMER_HANDLE_INVALID) return -1;

    /*
     * We use lazy cancellation: mark the entry as cancelled.
     * It will be freed when its slot is processed during a tick.
     * This avoids the O(n) search cost of immediate removal.
     */
    for (uint32_t i = 0; i < tw->wheel_size; i++) {
        for (TimerEntry *e = tw->slots[i]; e; e = e->next) {
            if (e->handle == handle && !e->cancelled) {
                e->cancelled = true;
                tw->pending--;
                return 0;
            }
        }
    }

    return -1;
}

/* ─── Tick Processing ────────────────────────────────────────────────────── */

int timer_tick(TimerWheel *tw)
{
    assert(tw != NULL);

    tw->current_tick++;
    uint32_t slot = tw->current_tick & tw->mask;

    int fired = 0;
    TimerEntry *prev = NULL;
    TimerEntry *e    = tw->slots[slot];

    while (e) {
        TimerEntry *next = e->next;

        if (e->cancelled) {
            /* Remove cancelled entry from the list */
            if (prev)
                prev->next = next;
            else
                tw->slots[slot] = next;
            free(e);
            e = next;
            continue;
        }

        if (e->expiry_tick <= tw->current_tick) {
            /* Timer has expired: fire callback */
            e->callback(e->handle, e->user_data);
            fired++;

            if (e->interval_ticks > 0) {
                /* Periodic: re-schedule */
                e->expiry_tick = tw->current_tick + e->interval_ticks;
                uint32_t new_slot = e->expiry_tick & tw->mask;

                /* Remove from current slot */
                if (prev)
                    prev->next = next;
                else
                    tw->slots[slot] = next;

                /* Insert into new slot */
                e->next = tw->slots[new_slot];
                tw->slots[new_slot] = e;
            } else {
                /* One-shot: remove and free */
                if (prev)
                    prev->next = next;
                else
                    tw->slots[slot] = next;
                tw->pending--;
                free(e);
            }

            e = next;
            continue;
        }

        prev = e;
        e = next;
    }

    return fired;
}

int timer_process(TimerWheel *tw)
{
    assert(tw != NULL);

    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);

    if (!tw->last_time_set) {
        tw->last_time     = now;
        tw->last_time_set = true;
        return 0;
    }

    uint64_t now_ms  = timespec_to_ms(&now);
    uint64_t last_ms = timespec_to_ms(&tw->last_time);
    uint64_t elapsed = now_ms - last_ms;

    uint64_t ticks_due = elapsed / tw->tick_ms;
    int total_fired = 0;

    for (uint64_t i = 0; i < ticks_due; i++) {
        total_fired += timer_tick(tw);
    }

    /* Advance last_time by the ticks we consumed (avoid drift) */
    if (ticks_due > 0) {
        uint64_t consumed_ms = ticks_due * tw->tick_ms;
        tw->last_time.tv_sec  += consumed_ms / 1000;
        tw->last_time.tv_nsec += (consumed_ms % 1000) * 1000000L;
        if (tw->last_time.tv_nsec >= 1000000000L) {
            tw->last_time.tv_sec++;
            tw->last_time.tv_nsec -= 1000000000L;
        }
    }

    return total_fired;
}

int timer_get_fd(const TimerWheel *tw)
{
    return tw ? tw->timerfd : -1;
}

size_t timer_pending_count(const TimerWheel *tw)
{
    return tw ? tw->pending : 0;
}
