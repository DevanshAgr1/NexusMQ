/**
 * @file dlq.h
 * @brief Dead-Letter Queue (DLQ) and Message TTL expiration engine for NexusMQ.
 *
 * EXTRA FEATURE: Automatically handles poison pills, unroutable payloads,
 * and messages whose TTL has lapsed before a consumer dequeued them.
 */

#pragma once

#include "nexusmq.h"
#include <stdio.h>

typedef enum {
    DLQ_REASON_TTL_EXPIRED = 1,
    DLQ_REASON_MAX_RETRIES = 2,
    DLQ_REASON_POISON_PILL = 3,
    DLQ_REASON_CORRUPTED   = 4
} dlq_reason_t;

typedef struct __attribute__((packed)) {
    uint64_t        msg_id;
    uint32_t        reason; /* dlq_reason_t */
    struct timespec dlq_timestamp;
    char            topic[NEXUSMQ_MAX_TOPIC_LEN];
    uint32_t        payload_len;
    char            payload[NEXUSMQ_MAX_PAYLOAD_SIZE];
} dlq_entry_t;

typedef struct {
    char            dlq_file_path[1024];
    int             fd;
    uint64_t        total_dead_messages;
    pthread_mutex_t lock;
} dlq_manager_t;

dlq_manager_t *dlq_init(const char *storage_dir);
int dlq_push(dlq_manager_t *dlq, const Message_t *msg, dlq_reason_t reason);
int dlq_inspect(dlq_manager_t *dlq, void (*callback)(const dlq_entry_t *entry));
void dlq_close(dlq_manager_t *dlq);
const char *dlq_reason_str(dlq_reason_t reason);
