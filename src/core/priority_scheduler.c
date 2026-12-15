/**
 * @file priority_scheduler.c
 * @brief Multi-level priority queue scheduler implementation.
 *
 * Design:
 *
 *   Level 0 (CRITICAL) ──► [ Q ] ──► dequeue first
 *   Level 1 (HIGH)     ──► [ Q ]
 *   Level 2 (MEDIUM)   ──► [ Q ]
 *   Level 3 (LOW)      ──► [ Q ] ──► dequeue last
 *
 * Each level maintains a doubly-linked FIFO queue.  scheduler_next()
 * scans from level 0 downward and returns the first available message.
 * Within the same level, messages are dispatched round-robin (FIFO).
 *
 * Aging:
 *   To prevent starvation, every call to scheduler_next() checks all
 *   messages in lower-priority queues.  If a message has been waiting
 *   longer than `aging_threshold_sec`, it is promoted to the next-higher
 *   priority level.  This guarantees that even LOW messages eventually
 *   reach CRITICAL priority and get dispatched.
 *
 * Preemption:
 *   CRITICAL messages bypass aging entirely and are always dispatched
 *   before any other priority level.
 *
 * Thread safety:
 *   A single mutex protects the entire scheduler.  For NexusMQ's
 *   throughput targets this is acceptable because scheduler_next()
 *   is called once per message dispatch, not per-byte.
 */

#include "priority_scheduler.h"

#include <assert.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/* ================================================================== */
/*  Internal data structures                                           */
/* ================================================================== */

/** A node in a per-level doubly-linked queue. */
typedef struct SchedNode {
    Message_t         msg;
    struct timespec   enqueue_time;   /**< When this message entered the scheduler. */
    struct SchedNode *prev;
    struct SchedNode *next;
} SchedNode;

/** Per-priority-level queue. */
typedef struct {
    SchedNode *head;
    SchedNode *tail;
    size_t     count;
} LevelQueue;

/** Full scheduler state. */
struct PriorityScheduler {
    LevelQueue          levels[NEXUSMQ_PRIORITY_LEVELS];
    SchedulerLevelStats level_stats[NEXUSMQ_PRIORITY_LEVELS];
    uint32_t            aging_threshold_sec;  /**< 0 = aging disabled. */
    pthread_mutex_t     lock;
};

/* ================================================================== */
/*  Internal helpers                                                   */
/* ================================================================== */

/** Get current wall-clock time. */
static void _now(struct timespec *ts)
{
    clock_gettime(CLOCK_REALTIME, ts);
}

/** Elapsed seconds between two timespecs. */
static double _elapsed_sec(const struct timespec *start,
                           const struct timespec *end)
{
    return (double)(end->tv_sec - start->tv_sec) +
           (double)(end->tv_nsec - start->tv_nsec) / 1e9;
}

/** Elapsed microseconds. */
static double _elapsed_us(const struct timespec *start,
                          const struct timespec *end)
{
    return _elapsed_sec(start, end) * 1e6;
}

/** Push a node to the back of a level queue. */
static void _lq_push(LevelQueue *q, SchedNode *node)
{
    node->next = NULL;
    node->prev = q->tail;
    if (q->tail) {
        q->tail->next = node;
    } else {
        q->head = node;
    }
    q->tail = node;
    q->count++;
}

/** Remove a specific node from a level queue. */
static void _lq_remove(LevelQueue *q, SchedNode *node)
{
    if (node->prev) node->prev->next = node->next;
    else            q->head = node->next;

    if (node->next) node->next->prev = node->prev;
    else            q->tail = node->prev;

    node->prev = node->next = NULL;
    q->count--;
}

/** Pop the front node from a level queue (NULL if empty). */
static SchedNode *_lq_pop_front(LevelQueue *q)
{
    SchedNode *node = q->head;
    if (node) _lq_remove(q, node);
    return node;
}

/**
 * Run the aging pass: promote messages that have waited too long.
 * Called with the scheduler lock held.
 */
static void _apply_aging(PriorityScheduler *sched)
{
    if (sched->aging_threshold_sec == 0) return;

    struct timespec now;
    _now(&now);

    /*
     * Walk levels from LOW (3) to HIGH (1).  CRITICAL (0) is never
     * demoted and needs no aging check.
     */
    for (int lvl = NEXUSMQ_PRIORITY_LEVELS - 1; lvl >= 1; lvl--) {
        LevelQueue *q = &sched->levels[lvl];
        SchedNode  *cur = q->head;
        while (cur) {
            SchedNode *next = cur->next;  /* Save — cur may move. */
            double waited = _elapsed_sec(&cur->enqueue_time, &now);
            if (waited >= (double)sched->aging_threshold_sec) {
                /* Promote to the next-higher level. */
                _lq_remove(q, cur);
                cur->msg.priority = (MessagePriority)(lvl - 1);
                _lq_push(&sched->levels[lvl - 1], cur);
                LOG_DEBUG("Aged msg_id=%lu: level %d → %d (waited %.1fs)",
                          (unsigned long)cur->msg.msg_id, lvl, lvl - 1,
                          waited);
            }
            cur = next;
        }
    }
}

/* ================================================================== */
/*  Public API                                                         */
/* ================================================================== */

/**
 * Create and initialise a new priority scheduler.
 */
PriorityScheduler *scheduler_init(void)
{
    PriorityScheduler *s = calloc(1, sizeof(PriorityScheduler));
    if (!s) {
        LOG_ERROR("Failed to allocate PriorityScheduler");
        return NULL;
    }

    for (int i = 0; i < NEXUSMQ_PRIORITY_LEVELS; i++) {
        s->levels[i].head  = NULL;
        s->levels[i].tail  = NULL;
        s->levels[i].count = 0;
        memset(&s->level_stats[i], 0, sizeof(SchedulerLevelStats));
    }

    s->aging_threshold_sec = 0;  /* Disabled by default. */
    pthread_mutex_init(&s->lock, NULL);

    LOG_INFO("Priority scheduler initialised (%d levels)",
             NEXUSMQ_PRIORITY_LEVELS);
    return s;
}

/**
 * Submit a message to the scheduler.
 *
 * The message is placed at the back of the queue corresponding to
 * its priority level.
 */
NmqStatus scheduler_submit(PriorityScheduler *sched, Message_t *msg)
{
    assert(sched != NULL && msg != NULL);
    if (!sched || !msg) return NMQ_ERR_INVAL;

    int lvl = (int)msg->priority;
    if (lvl < 0 || lvl >= NEXUSMQ_PRIORITY_LEVELS) {
        LOG_ERROR("Invalid priority %d for msg_id=%lu", lvl,
                  (unsigned long)msg->msg_id);
        return NMQ_ERR_INVAL;
    }

    SchedNode *node = malloc(sizeof(SchedNode));
    if (!node) {
        LOG_ERROR("Failed to allocate SchedNode");
        return NMQ_ERR_NOMEM;
    }
    node->msg  = *msg;
    node->prev = NULL;
    node->next = NULL;
    _now(&node->enqueue_time);

    pthread_mutex_lock(&sched->lock);
    _lq_push(&sched->levels[lvl], node);
    sched->level_stats[lvl].messages_submitted++;
    pthread_mutex_unlock(&sched->lock);

    LOG_DEBUG("Scheduled msg_id=%lu at priority %d",
              (unsigned long)msg->msg_id, lvl);
    return NMQ_OK;
}

/**
 * Retrieve the next message to dispatch.
 *
 * Performs an aging pass first, then scans from CRITICAL (0) to LOW (3)
 * and returns the first available message.
 *
 * @param sched  Scheduler handle.
 * @param out    Output buffer for the dequeued message.
 * @return NMQ_OK on success, NMQ_ERR_EMPTY if no messages are queued.
 */
NmqStatus scheduler_next(PriorityScheduler *sched, Message_t *out)
{
    assert(sched != NULL && out != NULL);
    if (!sched || !out) return NMQ_ERR_INVAL;

    pthread_mutex_lock(&sched->lock);

    /* Aging pass — promote starved messages. */
    _apply_aging(sched);

    /* Scan from highest to lowest priority. */
    for (int lvl = 0; lvl < NEXUSMQ_PRIORITY_LEVELS; lvl++) {
        SchedNode *node = _lq_pop_front(&sched->levels[lvl]);
        if (node) {
            *out = node->msg;

            /* Update statistics. */
            struct timespec now;
            _now(&now);
            double wait_us = _elapsed_us(&node->enqueue_time, &now);
            SchedulerLevelStats *st = &sched->level_stats[lvl];
            st->messages_dispatched++;
            /* Incremental average wait time. */
            st->avg_wait_time_us +=
                (wait_us - st->avg_wait_time_us) /
                (double)st->messages_dispatched;

            free(node);
            pthread_mutex_unlock(&sched->lock);

            LOG_DEBUG("Dispatching msg_id=%lu from level %d (waited %.1fµs)",
                      (unsigned long)out->msg_id, lvl, wait_us);
            return NMQ_OK;
        }
    }

    pthread_mutex_unlock(&sched->lock);
    return NMQ_ERR_EMPTY;
}

/**
 * Configure the aging threshold.
 *
 * @param aging_seconds  Seconds a message may wait before being promoted.
 *                       Set to 0 to disable aging.
 */
NmqStatus scheduler_set_aging(PriorityScheduler *sched, uint32_t aging_seconds)
{
    assert(sched != NULL);
    if (!sched) return NMQ_ERR_INVAL;

    pthread_mutex_lock(&sched->lock);
    sched->aging_threshold_sec = aging_seconds;
    pthread_mutex_unlock(&sched->lock);

    LOG_INFO("Scheduler aging set to %u seconds", aging_seconds);
    return NMQ_OK;
}

/**
 * Retrieve a snapshot of per-level statistics.
 */
NmqStatus scheduler_get_stats(const PriorityScheduler *sched,
                              SchedulerStats *out)
{
    assert(sched != NULL && out != NULL);
    if (!sched || !out) return NMQ_ERR_INVAL;

    PriorityScheduler *mut = (PriorityScheduler *)sched;
    pthread_mutex_lock(&mut->lock);
    for (int i = 0; i < NEXUSMQ_PRIORITY_LEVELS; i++) {
        out->levels[i] = mut->level_stats[i];
    }
    pthread_mutex_unlock(&mut->lock);
    return NMQ_OK;
}

/**
 * Destroy the scheduler and free all queued messages.
 */
void scheduler_destroy(PriorityScheduler *sched)
{
    if (!sched) return;

    pthread_mutex_lock(&sched->lock);
    for (int i = 0; i < NEXUSMQ_PRIORITY_LEVELS; i++) {
        SchedNode *cur = sched->levels[i].head;
        while (cur) {
            SchedNode *next = cur->next;
            free(cur);
            cur = next;
        }
        sched->levels[i].head  = NULL;
        sched->levels[i].tail  = NULL;
        sched->levels[i].count = 0;
    }
    pthread_mutex_unlock(&sched->lock);

    pthread_mutex_destroy(&sched->lock);
    free(sched);

    LOG_INFO("Priority scheduler destroyed");
}
