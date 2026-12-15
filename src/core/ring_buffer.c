/**
 * @file ring_buffer.c
 * @brief Implementation of the circular ring buffer for Linux and Windows 11.
 *
 * Concurrency design:
 *   - On Linux: PTHREAD_PROCESS_SHARED mutex + POSIX empty/filled counting semaphores.
 *   - On Windows 11: Cross-process atomic spin/futex lock + yield/sleep synchronization.
 *
 * Priority insertion:
 *   - When a CRITICAL message is enqueued, it is placed at the front of the
 *     buffer (before tail) for immediate O(1) preemption.
 */

#include "ring_buffer.h"

#include <assert.h>
#include <errno.h>
#include <string.h>

#if defined(_WIN32) || defined(_WIN64)
#include <windows.h>
#else
#include <unistd.h>
#endif

/* ================================================================== */
/*  CRC-32 (ISO 3309 / ITU-T V.42 polynomial)                        */
/* ================================================================== */

static uint32_t _crc32_table[256];
static bool     _crc32_table_ready = false;

static void _crc32_build_table(void)
{
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t crc = i;
        for (int j = 0; j < 8; j++) {
            crc = (crc >> 1) ^ ((crc & 1) ? 0xEDB88320U : 0U);
        }
        _crc32_table[i] = crc;
    }
    _crc32_table_ready = true;
}

uint32_t nmq_crc32(const void *data, size_t len)
{
    if (!_crc32_table_ready) _crc32_build_table();

    const uint8_t *p = (const uint8_t *)data;
    uint32_t crc = 0xFFFFFFFFU;
    for (size_t i = 0; i < len; i++) {
        crc = (crc >> 8) ^ _crc32_table[(crc ^ p[i]) & 0xFF];
    }
    return crc ^ 0xFFFFFFFFU;
}

static uint32_t _msg_compute_crc(const Message_t *msg)
{
    return nmq_crc32(msg, offsetof(Message_t, checksum));
}

static inline void _update_peak(RingBuffer *rb)
{
    if (rb->count > rb->stats.peak_usage) {
        rb->stats.peak_usage = rb->count;
    }
}

/* ================================================================== */
/*  Lock Helpers                                                       */
/* ================================================================== */

static inline void _rb_lock(RingBuffer *rb)
{
#if defined(_WIN32) || defined(_WIN64)
    int spin = 0;
    while (InterlockedCompareExchange(&rb->shm_lock, 1, 0) != 0) {
        if (++spin < 1000) {
            YieldProcessor();
        } else {
            Sleep(1);
        }
    }
#else
    sync_mutex_lock(&rb->mutex);
#endif
}

static inline void _rb_unlock(RingBuffer *rb)
{
#if defined(_WIN32) || defined(_WIN64)
    InterlockedExchange(&rb->shm_lock, 0);
#else
    sync_mutex_unlock(&rb->mutex);
#endif
}

/* ================================================================== */
/*  Public API                                                         */
/* ================================================================== */

NmqStatus ring_buffer_init(RingBuffer *rb)
{
    assert(rb != NULL);
    if (!rb) return NMQ_ERR_INVAL;

    memset(rb, 0, sizeof(*rb));

    rb->head            = 0;
    rb->tail            = 0;
    rb->count           = 0;
    rb->crit_count      = 0;
    rb->capacity        = MAX_QUEUE_SIZE;
    rb->sequence_number = 0;

#if defined(_WIN32) || defined(_WIN64)
    rb->shm_lock        = 0;
#else
    NmqStatus st = sync_mutex_init(&rb->mutex, /*process_shared=*/true);
    if (st != NMQ_OK) {
        LOG_ERROR("Failed to init ring buffer mutex");
        return st;
    }

    st = sync_sem_init(&rb->empty_sem, true, rb->capacity);
    if (st != NMQ_OK) {
        LOG_ERROR("Failed to init empty_sem");
        sync_mutex_destroy(&rb->mutex);
        return st;
    }

    st = sync_sem_init(&rb->filled_sem, true, 0);
    if (st != NMQ_OK) {
        LOG_ERROR("Failed to init filled_sem");
        sync_sem_destroy(&rb->empty_sem);
        sync_mutex_destroy(&rb->mutex);
        return st;
    }
#endif

    LOG_INFO("Ring buffer initialised: capacity=%u", rb->capacity);
    return NMQ_OK;
}

NmqStatus ring_buffer_enqueue(RingBuffer *rb, const Message_t *msg)
{
    assert(rb != NULL && msg != NULL);
    if (!rb || !msg) return NMQ_ERR_INVAL;

#if defined(_WIN32) || defined(_WIN64)
    int waits = 0;
    while (rb->count >= rb->capacity) {
        Sleep(1);
        if (++waits > 3000) return NMQ_ERR_AGAIN;
    }
#else
    NmqStatus st = sync_sem_wait(&rb->empty_sem);
    if (st != NMQ_OK) return st;
#endif

    _rb_lock(rb);

    Message_t staged = *msg;
    if (staged.msg_id == 0) {
        staged.msg_id = ++rb->sequence_number;
    } else {
        if (staged.msg_id > rb->sequence_number) {
            rb->sequence_number = staged.msg_id;
        }
    }
    clock_gettime(CLOCK_REALTIME, &staged.timestamp);
    staged.checksum = _msg_compute_crc(&staged);

    if (staged.priority == MSG_PRIORITY_CRITICAL) {
        if (rb->crit_count == rb->count) {
            /* All queued messages are CRITICAL (or queue empty): append at head in O(1) */
            rb->slots[rb->head] = staged;
            rb->head = (rb->head + 1) % rb->capacity;
        } else {
            /* Preempt non-criticals while preserving FIFO order among CRITICALs */
            rb->tail = (rb->tail == 0) ? rb->capacity - 1 : rb->tail - 1;
            for (uint32_t k = 0; k < rb->crit_count; k++) {
                uint32_t dst = (rb->tail + k) % rb->capacity;
                uint32_t src = (rb->tail + k + 1) % rb->capacity;
                rb->slots[dst] = rb->slots[src];
            }
            uint32_t insert_idx = (rb->tail + rb->crit_count) % rb->capacity;
            rb->slots[insert_idx] = staged;
        }
        rb->crit_count++;
    } else {
        rb->slots[rb->head] = staged;
        rb->head = (rb->head + 1) % rb->capacity;
    }

    rb->count++;
    rb->stats.total_enqueued++;
    _update_peak(rb);

    _rb_unlock(rb);

#if !defined(_WIN32) && !defined(_WIN64)
    sync_sem_post(&rb->filled_sem);
#endif

    LOG_DEBUG("Enqueued msg_id=%lu priority=%d topic='%s'",
              (unsigned long)staged.msg_id, staged.priority, staged.topic);
    return NMQ_OK;
}

NmqStatus ring_buffer_dequeue(RingBuffer *rb, Message_t *out)
{
    assert(rb != NULL && out != NULL);
    if (!rb || !out) return NMQ_ERR_INVAL;

#if defined(_WIN32) || defined(_WIN64)
    int waits = 0;
    while (rb->count == 0) {
        Sleep(1);
        if (++waits > 100) return NMQ_ERR_EMPTY;
    }
#else
    NmqStatus st = sync_sem_wait(&rb->filled_sem);
    if (st != NMQ_OK) return st;
#endif

    _rb_lock(rb);
    if (rb->count == 0) {
        _rb_unlock(rb);
        return NMQ_ERR_EMPTY;
    }

    *out = rb->slots[rb->tail];
    if (out->priority == MSG_PRIORITY_CRITICAL && rb->crit_count > 0) {
        rb->crit_count--;
    }
    rb->tail = (rb->tail + 1) % rb->capacity;
    rb->count--;
    rb->stats.total_dequeued++;

    _rb_unlock(rb);

#if !defined(_WIN32) && !defined(_WIN64)
    sync_sem_post(&rb->empty_sem);
#endif

    uint32_t expected_crc = _msg_compute_crc(out);
    if (out->checksum != expected_crc) {
        LOG_ERROR("CRC mismatch on msg_id=%lu: expected 0x%08X, got 0x%08X",
                  (unsigned long)out->msg_id, expected_crc, out->checksum);
        return NMQ_ERR_CORRUPT;
    }

    LOG_DEBUG("Dequeued msg_id=%lu priority=%d", (unsigned long)out->msg_id, out->priority);
    return NMQ_OK;
}

NmqStatus ring_buffer_peek(const RingBuffer *rb, Message_t *out)
{
    assert(rb != NULL && out != NULL);
    if (!rb || !out) return NMQ_ERR_INVAL;

    RingBuffer *mutable_rb = (RingBuffer *)rb;
    _rb_lock(mutable_rb);

    if (mutable_rb->count == 0) {
        _rb_unlock(mutable_rb);
        return NMQ_ERR_EMPTY;
    }

    *out = mutable_rb->slots[mutable_rb->tail];
    _rb_unlock(mutable_rb);
    return NMQ_OK;
}

bool ring_buffer_is_full(const RingBuffer *rb)
{
    assert(rb != NULL);
    return rb ? (rb->count >= rb->capacity) : true;
}

bool ring_buffer_is_empty(const RingBuffer *rb)
{
    assert(rb != NULL);
    return rb ? (rb->count == 0) : true;
}

NmqStatus ring_buffer_get_stats(const RingBuffer *rb, RingBufferStats *out)
{
    assert(rb != NULL && out != NULL);
    if (!rb || !out) return NMQ_ERR_INVAL;

    RingBuffer *mutable_rb = (RingBuffer *)rb;
    _rb_lock(mutable_rb);

    *out = mutable_rb->stats;
    _rb_unlock(mutable_rb);
    return NMQ_OK;
}
