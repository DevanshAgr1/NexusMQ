/**
 * @file sync_primitives.h
 * @brief Synchronization primitive wrappers for NexusMQ.
 *
 * Provides thin, error-checked wrappers around POSIX threading primitives
 * (mutexes, read-write locks, semaphores, barriers, condition variables,
 * and spinlocks).  Every wrapper converts raw pthread/POSIX return codes
 * into the unified NmqStatus enum and logs errors automatically.
 *
 * All primitives that support it can be initialised with
 * PTHREAD_PROCESS_SHARED so they work correctly in shared memory across
 * multiple processes — a requirement for the NexusMQ IPC architecture.
 */
#pragma once

#include "nexusmq.h"

/*
 * All public symbols are declared in include/nexusmq.h so that consumers
 * only need a single include.  This header exists for the implementation
 * file (sync_primitives.c) and for internal modules that want a narrower
 * include.
 */
