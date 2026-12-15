/**
 * @file metrics.h
 * @brief Real-time metrics and operational performance counters for NexusMQ.
 */

#pragma once

#include <stdint.h>
#include <stdbool.h>
#include <time.h>
#include <pthread.h>

typedef struct {
    uint64_t msgs_enqueued;
    uint64_t msgs_dequeued;
    uint64_t msgs_expired;
    uint64_t msgs_dlq;
    uint64_t wal_writes;
    uint64_t wal_bytes;
    uint64_t bytes_in;
    uint64_t bytes_out;
    uint32_t active_connections;
    uint32_t queue_depth;
    uint32_t queue_capacity;
    uint64_t priority_counts[4]; /* CRITICAL, HIGH, MEDIUM, LOW */
    double   throughput_in_msg_sec;
    double   throughput_out_msg_sec;
} nmq_metrics_snapshot_t;

typedef struct {
    pthread_mutex_t lock;
    uint64_t total_enqueued;
    uint64_t total_dequeued;
    uint64_t total_expired;
    uint64_t total_dlq;
    uint64_t total_wal_writes;
    uint64_t total_wal_bytes;
    uint64_t total_bytes_in;
    uint64_t total_bytes_out;
    uint32_t current_connections;
    uint64_t priority_counts[4];

    /* Rate calculation */
    struct timespec last_rate_check;
    uint64_t last_enqueued_count;
    uint64_t last_dequeued_count;
    double   current_in_rate;
    double   current_out_rate;
} nmq_metrics_t;

void metrics_init(nmq_metrics_t *m);
void metrics_inc_enqueued(nmq_metrics_t *m, int priority);
void metrics_inc_dequeued(nmq_metrics_t *m);
void metrics_inc_expired(nmq_metrics_t *m);
void metrics_inc_dlq(nmq_metrics_t *m);
void metrics_record_wal(nmq_metrics_t *m, size_t bytes);
void metrics_record_io(nmq_metrics_t *m, size_t in_bytes, size_t out_bytes);
void metrics_set_connections(nmq_metrics_t *m, uint32_t count);
void metrics_get_snapshot(nmq_metrics_t *m, uint32_t q_depth, uint32_t q_cap, nmq_metrics_snapshot_t *out);
void metrics_dump_stdout(const nmq_metrics_snapshot_t *snap);
