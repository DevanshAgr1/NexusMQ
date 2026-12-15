/**
 * @file nexusmq.h
 * @brief NexusMQ — Master public header for the distributed message queue system.
 *
 * This header aggregates all public type definitions, constants, logging macros,
 * and API declarations used across the NexusMQ system.  Every translation unit
 * that participates in NexusMQ should include this single header.
 *
 * Architecture overview:
 *   - Messages live in a lock-free ring buffer backed by POSIX shared memory.
 *   - A multi-level priority scheduler prevents starvation with aging.
 *   - A write-ahead log (WAL) guarantees durability across crashes.
 *   - A thread pool dispatches work to configurable worker threads.
 *   - Synchronization primitives wrap pthreads / POSIX semaphores for
 *     cross-process safety.
 *
 * @copyright 2026 NexusMQ Authors – MIT License
 */
#pragma once

#ifdef __cplusplus
extern "C" {
#endif

/* ------------------------------------------------------------------ */
/*  Standard includes required by the public API                      */
/* ------------------------------------------------------------------ */
#if defined(_WIN32) || defined(_WIN64)
#include "win_compat.h"
#endif
#include <stdint.h>
#include <stddef.h>
#include <stdbool.h>
#include <time.h>
#include <sys/types.h>
#include <pthread.h>
#include <semaphore.h>

/* ------------------------------------------------------------------ */
/*  Version                                                            */
/* ------------------------------------------------------------------ */
#define NEXUSMQ_VERSION_MAJOR  1
#define NEXUSMQ_VERSION_MINOR  0
#define NEXUSMQ_VERSION_PATCH  0
#define NEXUSMQ_VERSION_STRING "1.0.0"

/* ------------------------------------------------------------------ */
/*  Compile-time constants                                             */
/* ------------------------------------------------------------------ */

/** Maximum payload size for a single message (bytes). */
#define NEXUSMQ_MAX_PAYLOAD_SIZE   4096

/** Maximum topic name length including '\0'. */
#define NEXUSMQ_MAX_TOPIC_LEN      64

/** Default number of slots in a ring buffer. */
#define MAX_QUEUE_SIZE             8192

/** Default number of worker threads in the thread pool. */
#define NEXUSMQ_DEFAULT_POOL_SIZE  8

/** WAL segment rotation threshold (bytes). */
#define NEXUSMQ_WAL_SEGMENT_SIZE   (64U * 1024U * 1024U)  /* 64 MiB */

/** WAL magic number – "NXWL" in little-endian. */
#define NEXUSMQ_WAL_MAGIC          0x4C574E58U

/** Number of priority levels. */
#define NEXUSMQ_PRIORITY_LEVELS    4

/** Maximum shared-memory segment name length. */
#define NEXUSMQ_SHM_NAME_MAX       255

/* ------------------------------------------------------------------ */
/*  Logging macros                                                     */
/* ------------------------------------------------------------------ */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>

/**
 * Log levels mirror syslog severity.  The compile-time minimum is
 * controlled by defining NEXUSMQ_LOG_LEVEL before including this header;
 * messages below that level are compiled out entirely.
 */
typedef enum {
    NMQ_LOG_DEBUG = 0,
    NMQ_LOG_INFO  = 1,
    NMQ_LOG_WARN  = 2,
    NMQ_LOG_ERROR = 3,
    NMQ_LOG_FATAL = 4
} NmqLogLevel;

#ifndef NEXUSMQ_LOG_LEVEL
#define NEXUSMQ_LOG_LEVEL NMQ_LOG_DEBUG
#endif

/**
 * Internal logging helper – do not call directly.
 * Prints: [LEVEL] file:line (func) message\n
 */
#define _NMQ_LOG(level, tag, fmt, ...)                                       \
    do {                                                                      \
        if ((level) >= NEXUSMQ_LOG_LEVEL) {                                   \
            fprintf(stderr, "[%-5s] %s:%d (%s) " fmt "\n",                   \
                    (tag), __FILE__, __LINE__, __func__, ##__VA_ARGS__);       \
            if ((level) == NMQ_LOG_FATAL) { abort(); }                        \
        }                                                                      \
    } while (0)

#define LOG_DEBUG(fmt, ...) _NMQ_LOG(NMQ_LOG_DEBUG, "DEBUG", fmt, ##__VA_ARGS__)
#define LOG_INFO(fmt, ...)  _NMQ_LOG(NMQ_LOG_INFO,  "INFO",  fmt, ##__VA_ARGS__)
#define LOG_WARN(fmt, ...)  _NMQ_LOG(NMQ_LOG_WARN,  "WARN",  fmt, ##__VA_ARGS__)
#define LOG_ERROR(fmt, ...) _NMQ_LOG(NMQ_LOG_ERROR, "ERROR", fmt, ##__VA_ARGS__)
#define LOG_FATAL(fmt, ...) _NMQ_LOG(NMQ_LOG_FATAL, "FATAL", fmt, ##__VA_ARGS__)

/* ------------------------------------------------------------------ */
/*  Return / error codes                                               */
/* ------------------------------------------------------------------ */
typedef enum {
    NMQ_OK              =  0,  /**< Success. */
    NMQ_ERR_NOMEM       = -1,  /**< Memory allocation / mmap failure. */
    NMQ_ERR_FULL        = -2,  /**< Ring buffer full (would block). */
    NMQ_ERR_EMPTY       = -3,  /**< Ring buffer empty (nothing to dequeue). */
    NMQ_ERR_INVAL       = -4,  /**< Invalid argument. */
    NMQ_ERR_PERM        = -5,  /**< Permission denied. */
    NMQ_ERR_EXIST       = -6,  /**< Resource already exists. */
    NMQ_ERR_NOENT       = -7,  /**< Resource does not exist. */
    NMQ_ERR_TIMEOUT     = -8,  /**< Timed wait expired. */
    NMQ_ERR_IO          = -9,  /**< I/O or fsync failure. */
    NMQ_ERR_CORRUPT     = -10, /**< CRC mismatch / data corruption. */
    NMQ_ERR_SHUTDOWN    = -11, /**< Component is shutting down. */
    NMQ_ERR_AGAIN       = -12, /**< Try again (non-blocking path). */
    NMQ_ERR_INTERNAL    = -99  /**< Unexpected internal error. */
} NmqStatus;

/* ------------------------------------------------------------------ */
/*  Message types & priorities                                         */
/* ------------------------------------------------------------------ */

/** Priority levels — lower numeric value = higher priority. */
typedef enum {
    MSG_PRIORITY_CRITICAL = 0,
    MSG_PRIORITY_HIGH     = 1,
    MSG_PRIORITY_MEDIUM   = 2,
    MSG_PRIORITY_LOW      = 3
} MessagePriority;

/** Control-plane and data-plane message types. */
typedef enum {
    MSG_TYPE_PUBLISH   = 0,
    MSG_TYPE_SUBSCRIBE = 1,
    MSG_TYPE_ACK       = 2,
    MSG_TYPE_NACK      = 3,
    MSG_TYPE_HEARTBEAT = 4,
    MSG_TYPE_ADMIN     = 5
} MessageType;

/* ------------------------------------------------------------------ */
/*  Core message structure                                             */
/* ------------------------------------------------------------------ */

/**
 * @struct Message_t
 * @brief  Fixed-size message that sits in a ring-buffer slot.
 *
 * The struct is intentionally kept POD (Plain Old Data) so it can reside
 * directly in shared memory without serialisation.
 */
typedef struct {
    uint64_t         msg_id;                             /**< Monotonic sequence id. */
    pid_t            sender_pid;                         /**< PID of the producing process. */
    MessagePriority  priority;                           /**< Dispatch priority. */
    char             payload[NEXUSMQ_MAX_PAYLOAD_SIZE];  /**< Opaque message body. */
    uint32_t         payload_len;                        /**< Actual bytes in payload[]. */
    struct timespec  timestamp;                          /**< Wall-clock time at enqueue. */
    uint32_t         ttl_seconds;                        /**< Time-to-live; 0 = infinite. */
    char             topic[NEXUSMQ_MAX_TOPIC_LEN];       /**< Null-terminated topic string. */
    MessageType      msg_type;                           /**< See MessageType enum. */
    uint32_t         checksum;                           /**< CRC-32 over header + payload. */
} Message_t;

/* ------------------------------------------------------------------ */
/*  Ring buffer statistics                                             */
/* ------------------------------------------------------------------ */
typedef struct {
    uint64_t total_enqueued;   /**< Lifetime enqueue count. */
    uint64_t total_dequeued;   /**< Lifetime dequeue count. */
    uint64_t total_dropped;    /**< Messages dropped (buffer full, TTL, …). */
    uint64_t peak_usage;       /**< High-water mark of concurrent occupancy. */
} RingBufferStats;

/* ------------------------------------------------------------------ */
/*  Ring buffer                                                        */
/* ------------------------------------------------------------------ */

/**
 * @struct RingBuffer
 * @brief  Bounded circular buffer residing in shared memory.
 *
 * Access is protected by a PTHREAD_PROCESS_SHARED mutex and a pair of
 * POSIX semaphores (empty / filled) that allow blocking producers and
 * consumers across separate processes.
 */
typedef struct {
    Message_t        slots[MAX_QUEUE_SIZE];  /**< Pre-allocated message slots. */
    uint32_t         head;                   /**< Next write position. */
    uint32_t         tail;                   /**< Next read position. */
    uint32_t         count;                  /**< Current number of messages. */
    uint32_t         crit_count;             /**< Number of CRITICAL messages at front. */
    uint32_t         capacity;               /**< Always MAX_QUEUE_SIZE. */
    uint64_t         sequence_number;        /**< Global monotonic counter. */
#if defined(_WIN32) || defined(_WIN64)
    volatile long    shm_lock;               /**< Windows cross-process spin/atomic lock. */
#endif
    pthread_mutex_t  mutex;                  /**< Cross-process mutex. */
    sem_t            empty_sem;              /**< Counts empty slots. */
    sem_t            filled_sem;             /**< Counts filled slots. */
    RingBufferStats  stats;                  /**< Aggregate statistics. */
} RingBuffer;

/* ------------------------------------------------------------------ */
/*  Ring buffer API                                                     */
/* ------------------------------------------------------------------ */
NmqStatus ring_buffer_init(RingBuffer *rb);
NmqStatus ring_buffer_enqueue(RingBuffer *rb, const Message_t *msg);
NmqStatus ring_buffer_dequeue(RingBuffer *rb, Message_t *out);
NmqStatus ring_buffer_peek(const RingBuffer *rb, Message_t *out);
bool      ring_buffer_is_full(const RingBuffer *rb);
bool      ring_buffer_is_empty(const RingBuffer *rb);
NmqStatus ring_buffer_get_stats(const RingBuffer *rb, RingBufferStats *out);

/* ------------------------------------------------------------------ */
/*  Shared memory management                                           */
/* ------------------------------------------------------------------ */

/** Opaque handle returned by shm_create / shm_attach. */
typedef struct {
    int    fd;                               /**< File descriptor from shm_open(). */
    void  *addr;                             /**< mmap()'d base address. */
    size_t size;                             /**< Mapped region size in bytes. */
    char   name[NEXUSMQ_SHM_NAME_MAX + 1];  /**< Segment name (e.g. "/nmq_topic_X"). */
    bool   is_owner;                         /**< True if this handle created the segment. */
#if defined(_WIN32) || defined(_WIN64)
    void  *hMap;                             /**< Windows file mapping handle. */
#endif
} ShmSegment;

NmqStatus shm_segment_create(ShmSegment *seg, const char *name, size_t size);
NmqStatus shm_segment_attach(ShmSegment *seg, const char *name, size_t size);
NmqStatus shm_segment_detach(ShmSegment *seg);
NmqStatus shm_segment_destroy(ShmSegment *seg);
NmqStatus shm_segment_resize(ShmSegment *seg, size_t new_size);

/* ------------------------------------------------------------------ */
/*  Synchronization primitives                                         */
/* ------------------------------------------------------------------ */

/* -- Mutex --------------------------------------------------------- */
NmqStatus sync_mutex_init(pthread_mutex_t *mtx, bool process_shared);
NmqStatus sync_mutex_lock(pthread_mutex_t *mtx);
NmqStatus sync_mutex_unlock(pthread_mutex_t *mtx);
NmqStatus sync_mutex_trylock(pthread_mutex_t *mtx);
NmqStatus sync_mutex_destroy(pthread_mutex_t *mtx);

/* -- Read-write lock ----------------------------------------------- */
NmqStatus sync_rwlock_init(pthread_rwlock_t *rw, bool process_shared);
NmqStatus sync_rwlock_rdlock(pthread_rwlock_t *rw);
NmqStatus sync_rwlock_wrlock(pthread_rwlock_t *rw);
NmqStatus sync_rwlock_unlock(pthread_rwlock_t *rw);
NmqStatus sync_rwlock_destroy(pthread_rwlock_t *rw);

/* -- Semaphore ----------------------------------------------------- */
NmqStatus sync_sem_init(sem_t *sem, bool process_shared, unsigned int value);
NmqStatus sync_sem_wait(sem_t *sem);
NmqStatus sync_sem_post(sem_t *sem);
NmqStatus sync_sem_timedwait(sem_t *sem, const struct timespec *abs_timeout);
NmqStatus sync_sem_destroy(sem_t *sem);

/* -- Barrier ------------------------------------------------------- */
NmqStatus sync_barrier_init(pthread_barrier_t *bar, unsigned int count);
NmqStatus sync_barrier_wait(pthread_barrier_t *bar);
NmqStatus sync_barrier_destroy(pthread_barrier_t *bar);

/* -- Condition variable -------------------------------------------- */
NmqStatus sync_cond_init(pthread_cond_t *cond, bool process_shared);
NmqStatus sync_cond_wait(pthread_cond_t *cond, pthread_mutex_t *mtx);
NmqStatus sync_cond_signal(pthread_cond_t *cond);
NmqStatus sync_cond_broadcast(pthread_cond_t *cond);
NmqStatus sync_cond_destroy(pthread_cond_t *cond);

/* -- Spinlock ------------------------------------------------------ */
NmqStatus sync_spin_init(pthread_spinlock_t *lock, bool process_shared);
NmqStatus sync_spin_lock(pthread_spinlock_t *lock);
NmqStatus sync_spin_unlock(pthread_spinlock_t *lock);
NmqStatus sync_spin_destroy(pthread_spinlock_t *lock);

/* ------------------------------------------------------------------ */
/*  Thread pool                                                        */
/* ------------------------------------------------------------------ */

/** Per-worker statistics. */
typedef struct {
    uint64_t tasks_completed;   /**< Tasks finished by this worker. */
    double   avg_latency_us;    /**< Rolling average task latency (µs). */
} WorkerStats;

/** Opaque thread pool handle (defined in thread_pool.c). */
typedef struct ThreadPool ThreadPool;

/** Task function signature. */
typedef void (*TaskFunc)(void *arg);

ThreadPool *threadpool_create(size_t num_workers);
NmqStatus   threadpool_submit(ThreadPool *pool, TaskFunc func, void *arg);
NmqStatus   threadpool_shutdown(ThreadPool *pool, bool drain);
NmqStatus   threadpool_resize(ThreadPool *pool, size_t new_size);
NmqStatus   threadpool_get_stats(const ThreadPool *pool, WorkerStats *out,
                                 size_t *num_workers);

/* ------------------------------------------------------------------ */
/*  Priority scheduler                                                 */
/* ------------------------------------------------------------------ */

/** Per-level statistics. */
typedef struct {
    uint64_t messages_submitted;
    uint64_t messages_dispatched;
    double   avg_wait_time_us;
} SchedulerLevelStats;

typedef struct {
    SchedulerLevelStats levels[NEXUSMQ_PRIORITY_LEVELS];
} SchedulerStats;

/** Opaque scheduler handle (defined in priority_scheduler.c). */
typedef struct PriorityScheduler PriorityScheduler;

PriorityScheduler *scheduler_init(void);
NmqStatus          scheduler_submit(PriorityScheduler *sched, Message_t *msg);
NmqStatus          scheduler_next(PriorityScheduler *sched, Message_t *out);
NmqStatus          scheduler_set_aging(PriorityScheduler *sched,
                                       uint32_t aging_seconds);
NmqStatus          scheduler_get_stats(const PriorityScheduler *sched,
                                       SchedulerStats *out);
void               scheduler_destroy(PriorityScheduler *sched);

/* ------------------------------------------------------------------ */
/*  Write-Ahead Log (WAL)                                              */
/* ------------------------------------------------------------------ */

/** WAL record types. */
typedef enum {
    WAL_RECORD_ENQUEUE    = 1,
    WAL_RECORD_DEQUEUE    = 2,
    WAL_RECORD_CHECKPOINT = 3
} WAL_RecordType;

/** On-disk WAL record header (packed). */
typedef struct __attribute__((packed)) {
    uint32_t       magic;       /**< Must equal NEXUSMQ_WAL_MAGIC. */
    uint16_t       version;     /**< WAL format version (currently 1). */
    uint8_t        record_type; /**< WAL_RecordType. */
    uint64_t       msg_id;      /**< Associated message id. */
    struct timespec timestamp;  /**< Record creation time. */
    uint32_t       data_len;    /**< Length of trailing data[]. */
    /* Followed by data_len bytes of payload, then a uint32_t CRC-32. */
} WAL_RecordHeader;

/** Opaque WAL handle (defined in wal.c). */
typedef struct WAL WAL;

WAL      *wal_open(const char *directory);
NmqStatus wal_append(WAL *wal, WAL_RecordType type, uint64_t msg_id,
                     const void *data, uint32_t data_len);
NmqStatus wal_checkpoint(WAL *wal);
NmqStatus wal_recover(WAL *wal, RingBuffer *rb);
NmqStatus wal_compact(WAL *wal);
NmqStatus wal_close(WAL *wal);

/* ------------------------------------------------------------------ */
/*  Utility: CRC-32                                                    */
/* ------------------------------------------------------------------ */
uint32_t nmq_crc32(const void *data, size_t len);

#ifdef __cplusplus
}
#endif
