/**
 * @file metrics.c
 * @brief Metrics implementation for NexusMQ.
 */

#include "metrics.h"
#include <stdio.h>
#include <string.h>

void metrics_init(nmq_metrics_t *m) {
    if (!m) return;
    memset(m, 0, sizeof(*m));
    pthread_mutex_init(&m->lock, NULL);
    clock_gettime(CLOCK_MONOTONIC, &m->last_rate_check);
}

void metrics_inc_enqueued(nmq_metrics_t *m, int priority) {
    if (!m) return;
    pthread_mutex_lock(&m->lock);
    m->total_enqueued++;
    if (priority >= 0 && priority < 4) {
        m->priority_counts[priority]++;
    }
    pthread_mutex_unlock(&m->lock);
}

void metrics_inc_dequeued(nmq_metrics_t *m) {
    if (!m) return;
    pthread_mutex_lock(&m->lock);
    m->total_dequeued++;
    pthread_mutex_unlock(&m->lock);
}

void metrics_inc_expired(nmq_metrics_t *m) {
    if (!m) return;
    pthread_mutex_lock(&m->lock);
    m->total_expired++;
    pthread_mutex_unlock(&m->lock);
}

void metrics_inc_dlq(nmq_metrics_t *m) {
    if (!m) return;
    pthread_mutex_lock(&m->lock);
    m->total_dlq++;
    pthread_mutex_unlock(&m->lock);
}

void metrics_record_wal(nmq_metrics_t *m, size_t bytes) {
    if (!m) return;
    pthread_mutex_lock(&m->lock);
    m->total_wal_writes++;
    m->total_wal_bytes += bytes;
    pthread_mutex_unlock(&m->lock);
}

void metrics_record_io(nmq_metrics_t *m, size_t in_bytes, size_t out_bytes) {
    if (!m) return;
    pthread_mutex_lock(&m->lock);
    m->total_bytes_in += in_bytes;
    m->total_bytes_out += out_bytes;
    pthread_mutex_unlock(&m->lock);
}

void metrics_set_connections(nmq_metrics_t *m, uint32_t count) {
    if (!m) return;
    pthread_mutex_lock(&m->lock);
    m->current_connections = count;
    pthread_mutex_unlock(&m->lock);
}

void metrics_get_snapshot(nmq_metrics_t *m, uint32_t q_depth, uint32_t q_cap, nmq_metrics_snapshot_t *out) {
    if (!m || !out) return;
    pthread_mutex_lock(&m->lock);

    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    double elapsed = (now.tv_sec - m->last_rate_check.tv_sec) +
                     (now.tv_nsec - m->last_rate_check.tv_nsec) / 1e9;

    if (elapsed >= 0.5) {
        uint64_t diff_in = m->total_enqueued - m->last_enqueued_count;
        uint64_t diff_out = m->total_dequeued - m->last_dequeued_count;
        m->current_in_rate = diff_in / elapsed;
        m->current_out_rate = diff_out / elapsed;
        m->last_rate_check = now;
        m->last_enqueued_count = m->total_enqueued;
        m->last_dequeued_count = m->total_dequeued;
    }

    out->msgs_enqueued = m->total_enqueued;
    out->msgs_dequeued = m->total_dequeued;
    out->msgs_expired = m->total_expired;
    out->msgs_dlq = m->total_dlq;
    out->wal_writes = m->total_wal_writes;
    out->wal_bytes = m->total_wal_bytes;
    out->bytes_in = m->total_bytes_in;
    out->bytes_out = m->total_bytes_out;
    out->active_connections = m->current_connections;
    out->queue_depth = q_depth;
    out->queue_capacity = q_cap;
    for (int i = 0; i < 4; i++) {
        out->priority_counts[i] = m->priority_counts[i];
    }
    out->throughput_in_msg_sec = m->current_in_rate;
    out->throughput_out_msg_sec = m->current_out_rate;

    pthread_mutex_unlock(&m->lock);
}

void metrics_dump_stdout(const nmq_metrics_snapshot_t *s) {
    if (!s) return;
    printf("\n=== NexusMQ System Metrics ===\n");
    printf("Queue Depth:       %u / %u (%.1f%%)\n",
           s->queue_depth, s->queue_capacity,
           s->queue_capacity ? (s->queue_depth * 100.0 / s->queue_capacity) : 0.0);
    printf("Total Enqueued:    %lu (Rate: %.1f msg/s)\n", (unsigned long)s->msgs_enqueued, s->throughput_in_msg_sec);
    printf("Total Dequeued:    %lu (Rate: %.1f msg/s)\n", (unsigned long)s->msgs_dequeued, s->throughput_out_msg_sec);
    printf("Expired / Dropped: %lu\n", (unsigned long)s->msgs_expired);
    printf("Dead-Letter (DLQ): %lu\n", (unsigned long)s->msgs_dlq);
    printf("WAL Records Sync:  %lu (%lu bytes)\n", (unsigned long)s->wal_writes, (unsigned long)s->wal_bytes);
    printf("Active Clients:    %u\n", s->active_connections);
    printf("Priority Dist:     [CRITICAL: %lu | HIGH: %lu | MED: %lu | LOW: %lu]\n",
           (unsigned long)s->priority_counts[0], (unsigned long)s->priority_counts[1],
           (unsigned long)s->priority_counts[2], (unsigned long)s->priority_counts[3]);
    printf("==============================\n\n");
}
