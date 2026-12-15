/**
 * @file sync_primitives.c
 * @brief Implementation of synchronization primitive wrappers.
 *
 * Every function is a thin wrapper that:
 *   1. Validates input pointers (assert + runtime check).
 *   2. Calls the underlying POSIX primitive.
 *   3. Translates the return code into NmqStatus.
 *   4. Logs failures at ERROR level with errno detail.
 *
 * Key OS concepts used here:
 *
 *   Mutex (pthread_mutex_t)
 *     A mutual-exclusion lock.  Only one thread (or process, when
 *     PTHREAD_PROCESS_SHARED is set) may hold the lock at a time.
 *     Used to protect shared data structures such as the ring buffer.
 *
 *   Read-Write Lock (pthread_rwlock_t)
 *     Allows multiple concurrent readers OR a single writer.  Ideal
 *     for data that is read far more often than it is written, like
 *     the scheduler statistics.
 *
 *   Semaphore (sem_t)
 *     A counting semaphore.  sem_wait() decrements and blocks at zero;
 *     sem_post() increments and wakes one waiter.  NexusMQ uses a pair
 *     of semaphores (empty / filled) to implement a classic bounded-
 *     buffer producer-consumer pattern.
 *
 *   Barrier (pthread_barrier_t)
 *     Blocks all participating threads until a fixed count have
 *     arrived, then releases them all simultaneously.  Useful for
 *     coordinating startup: e.g. ensuring all workers are initialised
 *     before the first message is dispatched.
 *
 *   Condition Variable (pthread_cond_t)
 *     Allows a thread to sleep until a predicate becomes true.
 *     Always used together with a mutex: the thread locks the mutex,
 *     checks the predicate, and if false calls cond_wait (which
 *     atomically unlocks the mutex and sleeps).  signal() wakes one
 *     waiter; broadcast() wakes all.
 *
 *   Spinlock (pthread_spinlock_t)
 *     A lock where the waiting thread busy-spins rather than sleeping.
 *     Appropriate only for very short critical sections on
 *     multi-processor machines where the cost of a context switch
 *     exceeds the expected spin time.
 */

#include "sync_primitives.h"

#include <assert.h>
#include <errno.h>
#include <string.h>

/* ================================================================== */
/*  Internal helpers                                                   */
/* ================================================================== */

/**
 * Map a pthread / POSIX errno-style return code to NmqStatus.
 */
static NmqStatus _map_errno(int err)
{
    switch (err) {
        case 0:          return NMQ_OK;
        case ENOMEM:     return NMQ_ERR_NOMEM;
        case EINVAL:     return NMQ_ERR_INVAL;
        case EPERM:      return NMQ_ERR_PERM;
        case EBUSY:      return NMQ_ERR_AGAIN;
        case ETIMEDOUT:  return NMQ_ERR_TIMEOUT;
        case EDEADLK:    return NMQ_ERR_INTERNAL;
        default:         return NMQ_ERR_INTERNAL;
    }
}

/* ================================================================== */
/*  Mutex                                                              */
/* ================================================================== */

NmqStatus sync_mutex_init(pthread_mutex_t *mtx, bool process_shared)
{
    assert(mtx != NULL);
    if (!mtx) return NMQ_ERR_INVAL;

    pthread_mutexattr_t attr;
    int rc = pthread_mutexattr_init(&attr);
    if (rc != 0) {
        LOG_ERROR("pthread_mutexattr_init failed: %s", strerror(rc));
        return _map_errno(rc);
    }

    if (process_shared) {
        /*
         * PTHREAD_PROCESS_SHARED allows the mutex to be used by threads
         * in different processes — required when the mutex lives in
         * shared memory (mmap / shm_open).
         */
        rc = pthread_mutexattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
        if (rc != 0) {
            LOG_ERROR("pthread_mutexattr_setpshared failed: %s", strerror(rc));
            pthread_mutexattr_destroy(&attr);
            return _map_errno(rc);
        }
    }

    /* Use ERRORCHECK type in debug builds for extra safety. */
#ifndef NDEBUG
    pthread_mutexattr_settype(&attr, PTHREAD_MUTEX_ERRORCHECK);
#endif

    rc = pthread_mutex_init(mtx, &attr);
    pthread_mutexattr_destroy(&attr);

    if (rc != 0) {
        LOG_ERROR("pthread_mutex_init failed: %s", strerror(rc));
        return _map_errno(rc);
    }

    LOG_DEBUG("Mutex initialised (process_shared=%d)", process_shared);
    return NMQ_OK;
}

NmqStatus sync_mutex_lock(pthread_mutex_t *mtx)
{
    assert(mtx != NULL);
    if (!mtx) return NMQ_ERR_INVAL;

    int rc = pthread_mutex_lock(mtx);
    if (rc != 0) {
        LOG_ERROR("pthread_mutex_lock failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

NmqStatus sync_mutex_unlock(pthread_mutex_t *mtx)
{
    assert(mtx != NULL);
    if (!mtx) return NMQ_ERR_INVAL;

    int rc = pthread_mutex_unlock(mtx);
    if (rc != 0) {
        LOG_ERROR("pthread_mutex_unlock failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

NmqStatus sync_mutex_trylock(pthread_mutex_t *mtx)
{
    assert(mtx != NULL);
    if (!mtx) return NMQ_ERR_INVAL;

    int rc = pthread_mutex_trylock(mtx);
    if (rc == EBUSY) {
        /* Not an error — the caller expected this may fail. */
        return NMQ_ERR_AGAIN;
    }
    if (rc != 0) {
        LOG_ERROR("pthread_mutex_trylock failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

NmqStatus sync_mutex_destroy(pthread_mutex_t *mtx)
{
    assert(mtx != NULL);
    if (!mtx) return NMQ_ERR_INVAL;

    int rc = pthread_mutex_destroy(mtx);
    if (rc != 0) {
        LOG_WARN("pthread_mutex_destroy failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

/* ================================================================== */
/*  Read-Write Lock                                                    */
/* ================================================================== */

NmqStatus sync_rwlock_init(pthread_rwlock_t *rw, bool process_shared)
{
    assert(rw != NULL);
    if (!rw) return NMQ_ERR_INVAL;

    pthread_rwlockattr_t attr;
    int rc = pthread_rwlockattr_init(&attr);
    if (rc != 0) {
        LOG_ERROR("pthread_rwlockattr_init failed: %s", strerror(rc));
        return _map_errno(rc);
    }

    if (process_shared) {
        rc = pthread_rwlockattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
        if (rc != 0) {
            LOG_ERROR("pthread_rwlockattr_setpshared failed: %s", strerror(rc));
            pthread_rwlockattr_destroy(&attr);
            return _map_errno(rc);
        }
    }

    rc = pthread_rwlock_init(rw, &attr);
    pthread_rwlockattr_destroy(&attr);

    if (rc != 0) {
        LOG_ERROR("pthread_rwlock_init failed: %s", strerror(rc));
        return _map_errno(rc);
    }

    LOG_DEBUG("RWLock initialised (process_shared=%d)", process_shared);
    return NMQ_OK;
}

NmqStatus sync_rwlock_rdlock(pthread_rwlock_t *rw)
{
    assert(rw != NULL);
    if (!rw) return NMQ_ERR_INVAL;

    int rc = pthread_rwlock_rdlock(rw);
    if (rc != 0) {
        LOG_ERROR("pthread_rwlock_rdlock failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

NmqStatus sync_rwlock_wrlock(pthread_rwlock_t *rw)
{
    assert(rw != NULL);
    if (!rw) return NMQ_ERR_INVAL;

    int rc = pthread_rwlock_wrlock(rw);
    if (rc != 0) {
        LOG_ERROR("pthread_rwlock_wrlock failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

NmqStatus sync_rwlock_unlock(pthread_rwlock_t *rw)
{
    assert(rw != NULL);
    if (!rw) return NMQ_ERR_INVAL;

    int rc = pthread_rwlock_unlock(rw);
    if (rc != 0) {
        LOG_ERROR("pthread_rwlock_unlock failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

NmqStatus sync_rwlock_destroy(pthread_rwlock_t *rw)
{
    assert(rw != NULL);
    if (!rw) return NMQ_ERR_INVAL;

    int rc = pthread_rwlock_destroy(rw);
    if (rc != 0) {
        LOG_WARN("pthread_rwlock_destroy failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

/* ================================================================== */
/*  Semaphore                                                          */
/* ================================================================== */

NmqStatus sync_sem_init(sem_t *sem, bool process_shared, unsigned int value)
{
    assert(sem != NULL);
    if (!sem) return NMQ_ERR_INVAL;

    /*
     * sem_init(pshared, value):
     *   pshared != 0  → the semaphore is shared between processes
     *                    (it must reside in shared memory).
     *   value         → initial count.
     */
    if (sem_init(sem, process_shared ? 1 : 0, value) != 0) {
        int err = errno;
        LOG_ERROR("sem_init failed: %s", strerror(err));
        return _map_errno(err);
    }

    LOG_DEBUG("Semaphore initialised (process_shared=%d, value=%u)",
              process_shared, value);
    return NMQ_OK;
}

NmqStatus sync_sem_wait(sem_t *sem)
{
    assert(sem != NULL);
    if (!sem) return NMQ_ERR_INVAL;

    while (sem_wait(sem) != 0) {
        if (errno == EINTR) {
            /* Interrupted by a signal — retry. */
            continue;
        }
        int err = errno;
        LOG_ERROR("sem_wait failed: %s", strerror(err));
        return _map_errno(err);
    }
    return NMQ_OK;
}

NmqStatus sync_sem_post(sem_t *sem)
{
    assert(sem != NULL);
    if (!sem) return NMQ_ERR_INVAL;

    if (sem_post(sem) != 0) {
        int err = errno;
        LOG_ERROR("sem_post failed: %s", strerror(err));
        return _map_errno(err);
    }
    return NMQ_OK;
}

NmqStatus sync_sem_timedwait(sem_t *sem, const struct timespec *abs_timeout)
{
    assert(sem != NULL);
    if (!sem) return NMQ_ERR_INVAL;

    while (sem_timedwait(sem, abs_timeout) != 0) {
        if (errno == EINTR) continue;
        if (errno == ETIMEDOUT) return NMQ_ERR_TIMEOUT;
        int err = errno;
        LOG_ERROR("sem_timedwait failed: %s", strerror(err));
        return _map_errno(err);
    }
    return NMQ_OK;
}

NmqStatus sync_sem_destroy(sem_t *sem)
{
    assert(sem != NULL);
    if (!sem) return NMQ_ERR_INVAL;

    if (sem_destroy(sem) != 0) {
        int err = errno;
        LOG_WARN("sem_destroy failed: %s", strerror(err));
        return _map_errno(err);
    }
    return NMQ_OK;
}

/* ================================================================== */
/*  Barrier                                                            */
/* ================================================================== */

NmqStatus sync_barrier_init(pthread_barrier_t *bar, unsigned int count)
{
    assert(bar != NULL);
    if (!bar)      return NMQ_ERR_INVAL;
    if (count == 0) return NMQ_ERR_INVAL;

    int rc = pthread_barrier_init(bar, NULL, count);
    if (rc != 0) {
        LOG_ERROR("pthread_barrier_init(%u) failed: %s", count, strerror(rc));
        return _map_errno(rc);
    }

    LOG_DEBUG("Barrier initialised (count=%u)", count);
    return NMQ_OK;
}

NmqStatus sync_barrier_wait(pthread_barrier_t *bar)
{
    assert(bar != NULL);
    if (!bar) return NMQ_ERR_INVAL;

    int rc = pthread_barrier_wait(bar);
    /*
     * pthread_barrier_wait returns 0 for all but one thread, which
     * gets PTHREAD_BARRIER_SERIAL_THREAD.  Both are success.
     */
    if (rc != 0 && rc != PTHREAD_BARRIER_SERIAL_THREAD) {
        LOG_ERROR("pthread_barrier_wait failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

NmqStatus sync_barrier_destroy(pthread_barrier_t *bar)
{
    assert(bar != NULL);
    if (!bar) return NMQ_ERR_INVAL;

    int rc = pthread_barrier_destroy(bar);
    if (rc != 0) {
        LOG_WARN("pthread_barrier_destroy failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

/* ================================================================== */
/*  Condition Variable                                                 */
/* ================================================================== */

NmqStatus sync_cond_init(pthread_cond_t *cond, bool process_shared)
{
    assert(cond != NULL);
    if (!cond) return NMQ_ERR_INVAL;

    pthread_condattr_t attr;
    int rc = pthread_condattr_init(&attr);
    if (rc != 0) {
        LOG_ERROR("pthread_condattr_init failed: %s", strerror(rc));
        return _map_errno(rc);
    }

    if (process_shared) {
        rc = pthread_condattr_setpshared(&attr, PTHREAD_PROCESS_SHARED);
        if (rc != 0) {
            LOG_ERROR("pthread_condattr_setpshared failed: %s", strerror(rc));
            pthread_condattr_destroy(&attr);
            return _map_errno(rc);
        }
    }

    rc = pthread_cond_init(cond, &attr);
    pthread_condattr_destroy(&attr);

    if (rc != 0) {
        LOG_ERROR("pthread_cond_init failed: %s", strerror(rc));
        return _map_errno(rc);
    }

    LOG_DEBUG("Condition variable initialised (process_shared=%d)",
              process_shared);
    return NMQ_OK;
}

NmqStatus sync_cond_wait(pthread_cond_t *cond, pthread_mutex_t *mtx)
{
    assert(cond != NULL && mtx != NULL);
    if (!cond || !mtx) return NMQ_ERR_INVAL;

    int rc = pthread_cond_wait(cond, mtx);
    if (rc != 0) {
        LOG_ERROR("pthread_cond_wait failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

NmqStatus sync_cond_signal(pthread_cond_t *cond)
{
    assert(cond != NULL);
    if (!cond) return NMQ_ERR_INVAL;

    int rc = pthread_cond_signal(cond);
    if (rc != 0) {
        LOG_ERROR("pthread_cond_signal failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

NmqStatus sync_cond_broadcast(pthread_cond_t *cond)
{
    assert(cond != NULL);
    if (!cond) return NMQ_ERR_INVAL;

    int rc = pthread_cond_broadcast(cond);
    if (rc != 0) {
        LOG_ERROR("pthread_cond_broadcast failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

NmqStatus sync_cond_destroy(pthread_cond_t *cond)
{
    assert(cond != NULL);
    if (!cond) return NMQ_ERR_INVAL;

    int rc = pthread_cond_destroy(cond);
    if (rc != 0) {
        LOG_WARN("pthread_cond_destroy failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

/* ================================================================== */
/*  Spinlock                                                           */
/* ================================================================== */

NmqStatus sync_spin_init(pthread_spinlock_t *lock, bool process_shared)
{
    assert(lock != NULL);
    if (!lock) return NMQ_ERR_INVAL;

    int pshared = process_shared ? PTHREAD_PROCESS_SHARED
                                 : PTHREAD_PROCESS_PRIVATE;
    int rc = pthread_spin_init(lock, pshared);
    if (rc != 0) {
        LOG_ERROR("pthread_spin_init failed: %s", strerror(rc));
        return _map_errno(rc);
    }

    LOG_DEBUG("Spinlock initialised (process_shared=%d)", process_shared);
    return NMQ_OK;
}

NmqStatus sync_spin_lock(pthread_spinlock_t *lock)
{
    assert(lock != NULL);
    if (!lock) return NMQ_ERR_INVAL;

    int rc = pthread_spin_lock(lock);
    if (rc != 0) {
        LOG_ERROR("pthread_spin_lock failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

NmqStatus sync_spin_unlock(pthread_spinlock_t *lock)
{
    assert(lock != NULL);
    if (!lock) return NMQ_ERR_INVAL;

    int rc = pthread_spin_unlock(lock);
    if (rc != 0) {
        LOG_ERROR("pthread_spin_unlock failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}

NmqStatus sync_spin_destroy(pthread_spinlock_t *lock)
{
    assert(lock != NULL);
    if (!lock) return NMQ_ERR_INVAL;

    int rc = pthread_spin_destroy(lock);
    if (rc != 0) {
        LOG_WARN("pthread_spin_destroy failed: %s", strerror(rc));
        return _map_errno(rc);
    }
    return NMQ_OK;
}
