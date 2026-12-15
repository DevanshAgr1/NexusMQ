/**
 * @file nmqctl.c
 * @brief Admin Control CLI for NexusMQ (similar to rabbitmqctl / redis-cli).
 */

#include "nexusmq.h"
#include "../core/dlq.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#if !defined(_WIN32) && !defined(_WIN64)
#include <sys/mman.h>
#endif

static void print_banner(void) {
    printf("   _  __                     __  _______ \n");
    printf("  / |/ /__ __ _____ __ _____/  |/  / __ \\\n");
    printf(" /    / -_) \\ \\ / // (_-<___/ /|_/ / /_/ /\n");
    printf("/_/|_/\\__//_\\_\\\\_,_/___/  /_/  /_/\\___\\_\\\n");
    printf("    NexusMQ Broker Administration Utility\n\n");
}

static void print_help(const char *prog) {
    print_banner();
    printf("Usage: %s <command> [arguments]\n\n", prog);
    printf("Commands:\n");
    printf("  status            Show live broker shared memory status & ring buffer state\n");
    printf("  stats             Display high-level throughput and priority counters\n");
    printf("  purge             Clear all unconsumed messages from the ring buffer\n");
    printf("  dlq-list          Inspect poison-pill and expired messages in Dead-Letter Queue\n");
    printf("  dlq-purge         Purge all records from Dead-Letter Queue\n");
    printf("  wal-info          Show Write-Ahead Log files and disk persistence state\n");
    printf("  json              Output complete machine-readable telemetry JSON\n");
    printf("  help              Show this help message\n");
}

static void dlq_printer(const dlq_entry_t *e) {
    printf("  - ID: %-5lu | Reason: %-20s | Topic: %-15s | Payload: %s\n",
           (unsigned long)e->msg_id, dlq_reason_str((dlq_reason_t)e->reason), e->topic, e->payload);
}

static void print_json_escaped(const char *str) {
    if (!str) return;
    for (const char *p = str; *p; p++) {
        if (*p == '"') printf("\\\"");
        else if (*p == '\\') printf("\\\\");
        else if (*p == '\n') printf("\\n");
        else if (*p == '\r') printf("\\r");
        else if (*p == '\t') printf("\\t");
        else if ((unsigned char)*p < 32) printf(" ");
        else putchar(*p);
    }
}

static bool g_first_dlq_json = true;
static void dlq_json_callback(const dlq_entry_t *e) {
    if (!g_first_dlq_json) printf(",\n");
    g_first_dlq_json = false;
    printf("      {\"msg_id\": %lu, \"reason\": \"%s\", \"topic\": \"",
           (unsigned long)e->msg_id, dlq_reason_str((dlq_reason_t)e->reason));
    print_json_escaped(e->topic);
    printf("\", \"payload\": \"");
    print_json_escaped(e->payload);
    printf("\", \"timestamp\": %ld}", (long)e->dlq_timestamp.tv_sec);
}

int main(int argc, char *argv[]) {
    if (argc < 2 || strcmp(argv[1], "help") == 0 || strcmp(argv[1], "--help") == 0) {
        print_help(argv[0]);
        return 0;
    }

    const char *cmd = argv[1];

    if (strcmp(cmd, "status") == 0 || strcmp(cmd, "stats") == 0) {
        ShmSegment seg;
        if (shm_segment_attach(&seg, "/nexusmq_shm", sizeof(RingBuffer)) != NMQ_OK) {
            fprintf(stderr, "Error: Unable to attach to shared memory segment '/nexusmq_shm'.\n");
            fprintf(stderr, "Is 'nexusmq-broker' running?\n");
            return 1;
        }

        RingBuffer *rb = (RingBuffer *)seg.addr;
        RingBufferStats stats;
        ring_buffer_get_stats(rb, &stats);

        print_banner();
        printf("--- Shared Memory Status [/nexusmq_shm] ---\n");
        printf("  Ring Buffer Capacity: %u slots\n", rb->capacity);
        printf("  Current Queue Depth:  %u messages (%.1f%% full)\n",
               rb->count, (rb->count * 100.0) / (rb->capacity ? rb->capacity : 1));
        printf("  Head Index (Write):   %u\n", rb->head);
        printf("  Tail Index (Read):    %u\n", rb->tail);
        printf("  Global Sequence No:   %lu\n\n", (unsigned long)rb->sequence_number);

        printf("--- Lifetime Statistics ---\n");
        printf("  Total Enqueued:       %lu\n", (unsigned long)stats.total_enqueued);
        printf("  Total Dequeued:       %lu\n", (unsigned long)stats.total_dequeued);
        printf("  Total Dropped:        %lu\n", (unsigned long)stats.total_dropped);
        printf("  Peak Occupancy:       %lu slots\n", (unsigned long)stats.peak_usage);

        shm_segment_detach(&seg);
        return 0;
    }

    if (strcmp(cmd, "purge") == 0) {
        ShmSegment seg;
        if (shm_segment_attach(&seg, "/nexusmq_shm", sizeof(RingBuffer)) != NMQ_OK) {
            fprintf(stderr, "Error attaching to shared memory.\n");
            return 1;
        }

        RingBuffer *rb = (RingBuffer *)seg.addr;
#if defined(_WIN32) || defined(_WIN64)
        while (InterlockedCompareExchange(&rb->shm_lock, 1, 0) != 0) { Sleep(1); }
#else
        pthread_mutex_lock(&rb->mutex);
#endif
        uint32_t purged = rb->count;
        rb->head = 0;
        rb->tail = 0;
        rb->count = 0;
        rb->crit_count = 0;
#if defined(_WIN32) || defined(_WIN64)
        InterlockedExchange(&rb->shm_lock, 0);
#else
        pthread_mutex_unlock(&rb->mutex);
#endif

        printf("[OK] Successfully purged %u messages from the shared memory ring buffer.\n", purged);
        shm_segment_detach(&seg);
        return 0;
    }

    if (strcmp(cmd, "dlq-list") == 0) {
        print_banner();
        printf("--- Dead-Letter Queue (DLQ) Poison Message Audit ---\n");
        dlq_manager_t *dlq = dlq_init(".");
        if (!dlq) {
            printf("No DLQ archive found in current directory.\n");
            return 0;
        }
        int count = dlq_inspect(dlq, dlq_printer);
        printf("\nTotal Dead-Letter records: %d\n", count);
        dlq_close(dlq);
        return 0;
    }

    if (strcmp(cmd, "dlq-purge") == 0) {
#ifndef O_BINARY
#define O_BINARY 0
#endif
        int tfd = open("nexusmq_dlq.dat", O_WRONLY | O_TRUNC | O_BINARY);
        if (tfd >= 0) close(tfd);
        unlink("nexusmq_dlq.dat");
        printf("[OK] Successfully purged Dead-Letter Queue archive.\n");
        return 0;
    }

    if (strcmp(cmd, "wal-info") == 0) {
        print_banner();
        printf("--- Write-Ahead Log (WAL) Status ---\n");
#ifndef O_BINARY
#define O_BINARY 0
#endif
        int fd = open("nexusmq_wal.log", O_RDONLY | O_BINARY);
        if (fd < 0) {
            printf("WAL log file (nexusmq_wal.log) does not exist yet. Run broker first.\n");
        } else {
            off_t sz = lseek(fd, 0, SEEK_END);
            printf("  WAL Log File:      nexusmq_wal.log\n");
            printf("  Size on Disk:      %ld bytes\n", (long)sz);
            printf("  Durability Mode:   fsync on every commit\n");
            close(fd);
        }
        return 0;
    }

    if (strcmp(cmd, "json") == 0) {
        ShmSegment seg;
        bool shm_attached = (shm_segment_attach(&seg, "/nexusmq_shm", sizeof(RingBuffer)) == NMQ_OK);

        printf("{\n");
        printf("  \"status\": \"%s\",\n", shm_attached ? "online" : "offline");
        printf("  \"broker_running\": %s,\n", shm_attached ? "true" : "false");

        if (shm_attached) {
            RingBuffer *rb = (RingBuffer *)seg.addr;
            RingBufferStats stats;
            ring_buffer_get_stats(rb, &stats);

            printf("  \"shm\": {\n");
            printf("    \"segment\": \"/nexusmq_shm\",\n");
            printf("    \"size_bytes\": %zu,\n", sizeof(RingBuffer));
            printf("    \"capacity\": %u,\n", rb->capacity);
            printf("    \"count\": %u,\n", rb->count);
            printf("    \"head\": %u,\n", rb->head);
            printf("    \"tail\": %u,\n", rb->tail);
            printf("    \"sequence_number\": %lu,\n", (unsigned long)rb->sequence_number);
            printf("    \"percent_full\": %.2f\n", (rb->count * 100.0) / (rb->capacity ? rb->capacity : 1));
            printf("  },\n");

            printf("  \"stats\": {\n");
            printf("    \"total_enqueued\": %lu,\n", (unsigned long)stats.total_enqueued);
            printf("    \"total_dequeued\": %lu,\n", (unsigned long)stats.total_dequeued);
            printf("    \"total_dropped\": %lu,\n", (unsigned long)stats.total_dropped);
            printf("    \"peak_usage\": %lu\n", (unsigned long)stats.peak_usage);
            printf("  },\n");

            /* Slots preview */
            printf("  \"slots_preview\": [\n");
            uint32_t active = rb->count;
            uint32_t limit = active > 32 ? 32 : active;
            for (uint32_t i = 0; i < limit; i++) {
                uint32_t idx = (rb->tail + i) % (rb->capacity ? rb->capacity : 1);
                const Message_t *m = &rb->slots[idx];
                printf("    {\"slot_idx\": %u, \"msg_id\": %lu, \"priority\": %d, \"sender_pid\": %d, \"topic\": \"",
                       idx, (unsigned long)m->msg_id, (int)m->priority, (int)m->sender_pid);
                print_json_escaped(m->topic);
                printf("\", \"payload\": \"");
                print_json_escaped(m->payload);
                printf("\", \"timestamp\": %ld, \"ttl\": %u}%s\n",
                       (long)m->timestamp.tv_sec, m->ttl_seconds, (i + 1 < limit) ? "," : "");
            }
            printf("  ],\n");

            shm_segment_detach(&seg);
        } else {
            printf("  \"shm\": null,\n");
            printf("  \"stats\": null,\n");
            printf("  \"slots_preview\": [],\n");
        }

        /* WAL file */
        long wal_size = 0;
#ifndef O_BINARY
#define O_BINARY 0
#endif
        int wal_fd = open("nexusmq_wal.log", O_RDONLY | O_BINARY);
        if (wal_fd >= 0) {
            wal_size = (long)lseek(wal_fd, 0, SEEK_END);
            close(wal_fd);
        }
        printf("  \"wal\": {\n");
        printf("    \"exists\": %s,\n", wal_fd >= 0 ? "true" : "false");
        printf("    \"file\": \"nexusmq_wal.log\",\n");
        printf("    \"size_bytes\": %ld\n", wal_size);
        printf("  },\n");

        /* DLQ */
        printf("  \"dlq\": {\n");
        dlq_manager_t *dlq = dlq_init(".");
        if (dlq) {
            printf("    \"entries\": [\n");
            g_first_dlq_json = true;
            int count = dlq_inspect(dlq, dlq_json_callback);
            printf("\n    ],\n");
            printf("    \"count\": %d\n", count);
            dlq_close(dlq);
        } else {
            printf("    \"entries\": [],\n");
            printf("    \"count\": 0\n");
        }
        printf("  }\n");

        printf("}\n");
        return 0;
    }

    fprintf(stderr, "Unknown command: '%s'. Run '%s help' for usage.\n", cmd, argv[0]);
    return 1;
}
