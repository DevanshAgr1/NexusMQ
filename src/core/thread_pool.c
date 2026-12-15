/**
 * @file thread_pool.c
 * @brief Worker thread pool implementation for NexusMQ.
 *
 * Architecture:
 *
 *   ┌────────────┐  submit()   ┌────────────────┐
 *   │  Caller    │ ──────────► │  Global Task Q  │
 *   └────────────┘             └───────┬────────┘
 *                                      │
 *                     ┌────────────────┼────────────────┐
 *                     ▼                ▼                ▼
 *               ┌──────────┐    ┌──────────┐    ┌──────────┐
 *               │ Worker 0 │    │ Worker 1 │    │ Worker N │
 *               │ (local Q)│    │ (local Q)│    │ (local Q)│
 *               └──────────┘    └──────────┘    └──────────┘
 *                     ▲                               │
 *                     └───────── steal ───────────────┘
 *
 * Work-stealing:
 *   Each worker has a local deque.  When the global queue is empty,
 *   a worker tries to steal a task from a random peer's local deque.
 *   This keeps all cores busy without centralised contention.
 *
 * Dynamic scaling:
 *   threadpool_resize() can grow or shrink the pool at runtime.
 *   Shrinking sets a "stop" flag on excess workers and waits for them
 *   to drain their local queues before joining.
 *
 * Graceful shutdown:
 *   threadpool_shutdown(pool, drain=true) waits for all submitted tasks
 *   to complete before joining threads.  drain=false cancels pending
 *   tasks and joins immediately.
 *
 * Thread-local storage:
 *   Each worker's index and stats pointer are stored in a
 *   pthread_key_t so that task functions can query them.
 */

#include "thread_pool.h"

#include <assert.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/* ================================================================== */
/*  Internal data structures                                           */
/* ================================================================== */

/** A single unit of work. */
typedef struct TaskNode {
    TaskFunc         func;   /**< Function to execute. */
    void            *arg;    /**< Argument passed to func. */
    struct TaskNode *next;   /**< Linked-list pointer. */
} TaskNode;

/** FIFO task queue (singly-linked list with tail pointer). */
typedef struct {
    TaskNode        *head;
    TaskNode        *tail;
    size_t           count;
    pthread_mutex_t  lock;
} TaskQueue;

/** Per-worker context. */
typedef struct {
    pthread_t        thread;
    size_t           id;
    bool             stop;          /**< Signal this worker to exit. */
    TaskQueue        local_queue;   /**< Work-steal source / sink. */
    WorkerStats      stats;
    struct ThreadPool *pool;        /**< Back-pointer to parent pool. */
} Worker;

/** Thread pool — the full definition of the opaque handle. */
struct ThreadPool {
    Worker          *workers;
    size_t           num_workers;
    size_t           max_workers;    /**< Allocated capacity of workers[]. */

    /* Global shared task queue. */
    TaskQueue        global_queue;

    /* Condition variable to wake idle workers. */
    pthread_mutex_t  pool_lock;
    pthread_cond_t   work_available;
    pthread_cond_t   work_done;      /**< Signalled when a task finishes. */

    bool             shutdown;       /**< True when shutting down. */
    bool             drain;          /**< If true, finish pending work first. */
    size_t           active_tasks;   /**< Number of tasks currently running. */
};

/* Thread-local key for worker context. */
static pthread_key_t  _tls_worker_key;
static pthread_once_t _tls_once = PTHREAD_ONCE_INIT;

static void _tls_init(void) { pthread_key_create(&_tls_worker_key, NULL); }

/* ================================================================== */
/*  Task queue helpers                                                 */
/* ================================================================== */

static void _tq_init(TaskQueue *q)
{
    q->head  = NULL;
    q->tail  = NULL;
    q->count = 0;
    pthread_mutex_init(&q->lock, NULL);
}

static void _tq_push(TaskQueue *q, TaskNode *node)
{
    node->next = NULL;
    pthread_mutex_lock(&q->lock);
    if (q->tail) {
        q->tail->next = node;
    } else {
        q->head = node;
    }
    q->tail = node;
    q->count++;
    pthread_mutex_unlock(&q->lock);
}

static TaskNode *_tq_pop(TaskQueue *q)
{
    pthread_mutex_lock(&q->lock);
    TaskNode *node = q->head;
    if (node) {
        q->head = node->next;
        if (!q->head) q->tail = NULL;
        q->count--;
    }
    pthread_mutex_unlock(&q->lock);
    return node;
}

/** Try to steal a task from another queue (called without holding q->lock). */
static TaskNode *_tq_steal(TaskQueue *q)
{
    return _tq_pop(q);  /* Same logic; just a semantic alias. */
}

static void _tq_destroy(TaskQueue *q)
{
    TaskNode *cur = q->head;
    while (cur) {
        TaskNode *next = cur->next;
        free(cur);
        cur = next;
    }
    q->head = q->tail = NULL;
    q->count = 0;
    pthread_mutex_destroy(&q->lock);
}

/* ================================================================== */
/*  Worker thread function                                             */
/* ================================================================== */

/**
 * Get the current time in microseconds (for latency tracking).
 */
static double _now_us(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (double)ts.tv_sec * 1e6 + (double)ts.tv_nsec / 1e3;
}

static void *_worker_main(void *arg)
{
    Worker     *self = (Worker *)arg;
    ThreadPool *pool = self->pool;

    pthread_once(&_tls_once, _tls_init);
    pthread_setspecific(_tls_worker_key, self);

    LOG_DEBUG("Worker %zu started", self->id);

    while (1) {
        TaskNode *task = NULL;

        /* 1. Try the global queue. */
        task = _tq_pop(&pool->global_queue);

        /* 2. Try our local queue. */
        if (!task) {
            task = _tq_pop(&self->local_queue);
        }

        /* 3. Work-stealing: try a random peer's local queue. */
        if (!task && pool->num_workers > 1) {
            size_t victim = (self->id + 1) % pool->num_workers;
            for (size_t i = 0; i < pool->num_workers - 1 && !task; i++) {
                if (victim != self->id) {
                    task = _tq_steal(&pool->workers[victim].local_queue);
                }
                victim = (victim + 1) % pool->num_workers;
            }
        }

        if (task) {
            /* Execute the task. */
            double start = _now_us();

            pthread_mutex_lock(&pool->pool_lock);
            pool->active_tasks++;
            pthread_mutex_unlock(&pool->pool_lock);

            task->func(task->arg);

            double elapsed = _now_us() - start;
            self->stats.tasks_completed++;
            /* Incremental average. */
            self->stats.avg_latency_us +=
                (elapsed - self->stats.avg_latency_us) /
                (double)self->stats.tasks_completed;

            free(task);

            pthread_mutex_lock(&pool->pool_lock);
            pool->active_tasks--;
            pthread_cond_signal(&pool->work_done);
            pthread_mutex_unlock(&pool->pool_lock);

            continue;  /* Immediately look for more work. */
        }

        /* No work found — wait on condition variable. */
        pthread_mutex_lock(&pool->pool_lock);

        /* Check termination conditions while holding the lock. */
        if (self->stop) {
            pthread_mutex_unlock(&pool->pool_lock);
            break;
        }
        if (pool->shutdown) {
            if (!pool->drain || pool->global_queue.count == 0) {
                pthread_mutex_unlock(&pool->pool_lock);
                break;
            }
        }

        pthread_cond_wait(&pool->work_available, &pool->pool_lock);
        pthread_mutex_unlock(&pool->pool_lock);
    }

    LOG_DEBUG("Worker %zu exiting (completed %lu tasks)",
              self->id, (unsigned long)self->stats.tasks_completed);
    return NULL;
}

/* ================================================================== */
/*  Public API                                                         */
/* ================================================================== */

/**
 * Create a thread pool with `num_workers` threads.
 *
 * @param num_workers  Number of worker threads (0 → NEXUSMQ_DEFAULT_POOL_SIZE).
 * @return Opaque pool handle, or NULL on failure.
 */
ThreadPool *threadpool_create(size_t num_workers)
{
    if (num_workers == 0) num_workers = NEXUSMQ_DEFAULT_POOL_SIZE;

    ThreadPool *pool = calloc(1, sizeof(ThreadPool));
    if (!pool) {
        LOG_ERROR("Failed to allocate ThreadPool");
        return NULL;
    }

    pool->max_workers = num_workers * 2;  /* Allow room for resize. */
    pool->workers     = calloc(pool->max_workers, sizeof(Worker));
    if (!pool->workers) {
        LOG_ERROR("Failed to allocate workers array");
        free(pool);
        return NULL;
    }

    _tq_init(&pool->global_queue);
    pthread_mutex_init(&pool->pool_lock, NULL);
    pthread_cond_init(&pool->work_available, NULL);
    pthread_cond_init(&pool->work_done, NULL);
    pool->shutdown     = false;
    pool->drain        = false;
    pool->active_tasks = 0;
    pool->num_workers  = num_workers;

    /* Spawn workers. */
    for (size_t i = 0; i < num_workers; i++) {
        Worker *w = &pool->workers[i];
        w->id   = i;
        w->stop = false;
        w->pool = pool;
        memset(&w->stats, 0, sizeof(w->stats));
        _tq_init(&w->local_queue);

        int rc = pthread_create(&w->thread, NULL, _worker_main, w);
        if (rc != 0) {
            LOG_ERROR("pthread_create for worker %zu failed: %s",
                      i, strerror(rc));
            /* Shut down already-created workers. */
            pool->num_workers = i;
            threadpool_shutdown(pool, false);
            return NULL;
        }
    }

    LOG_INFO("Thread pool created: %zu workers", num_workers);
    return pool;
}

/**
 * Submit a task to the thread pool.
 *
 * The task is added to the global queue and one idle worker is woken.
 */
NmqStatus threadpool_submit(ThreadPool *pool, TaskFunc func, void *arg)
{
    assert(pool != NULL && func != NULL);
    if (!pool || !func) return NMQ_ERR_INVAL;

    pthread_mutex_lock(&pool->pool_lock);
    if (pool->shutdown) {
        pthread_mutex_unlock(&pool->pool_lock);
        LOG_WARN("Rejecting task: pool is shutting down");
        return NMQ_ERR_SHUTDOWN;
    }
    pthread_mutex_unlock(&pool->pool_lock);

    TaskNode *node = malloc(sizeof(TaskNode));
    if (!node) {
        LOG_ERROR("Failed to allocate TaskNode");
        return NMQ_ERR_NOMEM;
    }
    node->func = func;
    node->arg  = arg;
    node->next = NULL;

    _tq_push(&pool->global_queue, node);

    /* Wake one worker. */
    pthread_mutex_lock(&pool->pool_lock);
    pthread_cond_signal(&pool->work_available);
    pthread_mutex_unlock(&pool->pool_lock);

    return NMQ_OK;
}

/**
 * Shut down the thread pool.
 *
 * @param pool   Pool handle.
 * @param drain  If true, wait for all queued tasks to complete.
 *               If false, discard pending tasks immediately.
 */
NmqStatus threadpool_shutdown(ThreadPool *pool, bool drain)
{
    assert(pool != NULL);
    if (!pool) return NMQ_ERR_INVAL;

    pthread_mutex_lock(&pool->pool_lock);
    pool->shutdown = true;
    pool->drain    = drain;
    pthread_cond_broadcast(&pool->work_available);
    pthread_mutex_unlock(&pool->pool_lock);

    if (drain) {
        /* Wait until all tasks are done. */
        pthread_mutex_lock(&pool->pool_lock);
        while (pool->global_queue.count > 0 || pool->active_tasks > 0) {
            pthread_cond_wait(&pool->work_done, &pool->pool_lock);
        }
        pthread_mutex_unlock(&pool->pool_lock);
    }

    /* Join all worker threads. */
    for (size_t i = 0; i < pool->num_workers; i++) {
        pool->workers[i].stop = true;
    }
    /* Wake everyone again so they see the stop flag. */
    pthread_mutex_lock(&pool->pool_lock);
    pthread_cond_broadcast(&pool->work_available);
    pthread_mutex_unlock(&pool->pool_lock);

    for (size_t i = 0; i < pool->num_workers; i++) {
        pthread_join(pool->workers[i].thread, NULL);
        _tq_destroy(&pool->workers[i].local_queue);
    }

    /* Clean up. */
    _tq_destroy(&pool->global_queue);
    pthread_mutex_destroy(&pool->pool_lock);
    pthread_cond_destroy(&pool->work_available);
    pthread_cond_destroy(&pool->work_done);
    free(pool->workers);
    free(pool);

    LOG_INFO("Thread pool shut down (drain=%d)", drain);
    return NMQ_OK;
}

/**
 * Dynamically resize the thread pool.
 *
 * Growing:  Spawn new workers.
 * Shrinking: Signal excess workers to stop, then join them.
 */
NmqStatus threadpool_resize(ThreadPool *pool, size_t new_size)
{
    assert(pool != NULL);
    if (!pool)        return NMQ_ERR_INVAL;
    if (new_size == 0) return NMQ_ERR_INVAL;

    pthread_mutex_lock(&pool->pool_lock);
    if (pool->shutdown) {
        pthread_mutex_unlock(&pool->pool_lock);
        return NMQ_ERR_SHUTDOWN;
    }

    size_t old_size = pool->num_workers;

    if (new_size == old_size) {
        pthread_mutex_unlock(&pool->pool_lock);
        return NMQ_OK;
    }

    if (new_size > old_size) {
        /* Growing — may need to realloc workers array. */
        if (new_size > pool->max_workers) {
            size_t new_max = new_size * 2;
            Worker *tmp = realloc(pool->workers, new_max * sizeof(Worker));
            if (!tmp) {
                pthread_mutex_unlock(&pool->pool_lock);
                LOG_ERROR("Failed to grow workers array");
                return NMQ_ERR_NOMEM;
            }
            pool->workers     = tmp;
            pool->max_workers = new_max;
        }

        for (size_t i = old_size; i < new_size; i++) {
            Worker *w = &pool->workers[i];
            memset(w, 0, sizeof(*w));
            w->id   = i;
            w->stop = false;
            w->pool = pool;
            _tq_init(&w->local_queue);

            int rc = pthread_create(&w->thread, NULL, _worker_main, w);
            if (rc != 0) {
                LOG_ERROR("pthread_create for worker %zu failed: %s",
                          i, strerror(rc));
                pool->num_workers = i;
                pthread_mutex_unlock(&pool->pool_lock);
                return NMQ_ERR_INTERNAL;
            }
        }
        pool->num_workers = new_size;
        pthread_mutex_unlock(&pool->pool_lock);

    } else {
        /* Shrinking — stop excess workers. */
        for (size_t i = new_size; i < old_size; i++) {
            pool->workers[i].stop = true;
        }
        pool->num_workers = new_size;
        pthread_cond_broadcast(&pool->work_available);
        pthread_mutex_unlock(&pool->pool_lock);

        for (size_t i = new_size; i < old_size; i++) {
            pthread_join(pool->workers[i].thread, NULL);
            _tq_destroy(&pool->workers[i].local_queue);
        }
    }

    LOG_INFO("Thread pool resized: %zu → %zu workers", old_size, new_size);
    return NMQ_OK;
}

/**
 * Get per-worker statistics.
 *
 * @param pool        Pool handle.
 * @param out         Caller-allocated array of WorkerStats.
 * @param num_workers [in/out] On input: capacity of `out`.
 *                    On output: actual number of workers written.
 */
NmqStatus threadpool_get_stats(const ThreadPool *pool, WorkerStats *out,
                               size_t *num_workers)
{
    assert(pool != NULL && out != NULL && num_workers != NULL);
    if (!pool || !out || !num_workers) return NMQ_ERR_INVAL;

    size_t n = (*num_workers < pool->num_workers)
                   ? *num_workers
                   : pool->num_workers;

    for (size_t i = 0; i < n; i++) {
        out[i] = pool->workers[i].stats;
    }
    *num_workers = n;
    return NMQ_OK;
}
