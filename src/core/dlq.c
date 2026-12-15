/**
 * @file dlq.c
 * @brief Dead-Letter Queue (DLQ) implementation for NexusMQ.
 */

#include "dlq.h"
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>

const char *dlq_reason_str(dlq_reason_t reason) {
    switch (reason) {
        case DLQ_REASON_TTL_EXPIRED: return "TTL_EXPIRED";
        case DLQ_REASON_MAX_RETRIES: return "MAX_RETRIES_EXCEEDED";
        case DLQ_REASON_POISON_PILL: return "POISON_PILL";
        case DLQ_REASON_CORRUPTED:   return "CORRUPTED_CHECKSUM";
        default: return "UNKNOWN";
    }
}

dlq_manager_t *dlq_init(const char *storage_dir) {
    if (!storage_dir) storage_dir = ".";
    dlq_manager_t *d = (dlq_manager_t *)calloc(1, sizeof(dlq_manager_t));
    if (!d) return NULL;

    snprintf(d->dlq_file_path, sizeof(d->dlq_file_path), "%s/nexusmq_dlq.dat", storage_dir);
    pthread_mutex_init(&d->lock, NULL);

#ifndef O_BINARY
#define O_BINARY 0
#endif

    int fd = open(d->dlq_file_path, O_CREAT | O_RDWR | O_BINARY, 0644);
    if (fd < 0) {
        free(d);
        return NULL;
    }

    /* Count existing DLQ records and release handle so external purge tools never lock */
    off_t sz = lseek(fd, 0, SEEK_END);
    if (sz > 0) {
        d->total_dead_messages = (uint64_t)(sz / sizeof(dlq_entry_t));
    }
    close(fd);
    d->fd = -1;

    return d;
}

int dlq_push(dlq_manager_t *dlq, const Message_t *msg, dlq_reason_t reason) {
    if (!dlq || !msg) return -1;

    pthread_mutex_lock(&dlq->lock);

    dlq_entry_t entry;
    memset(&entry, 0, sizeof(entry));
    entry.msg_id = msg->msg_id;
    entry.reason = (uint32_t)reason;
    clock_gettime(CLOCK_REALTIME, &entry.dlq_timestamp);
    strncpy(entry.topic, msg->topic, sizeof(entry.topic) - 1);
    entry.payload_len = msg->payload_len;
    if (msg->payload_len > 0) {
        size_t copy_sz = msg->payload_len > sizeof(entry.payload) ? sizeof(entry.payload) : msg->payload_len;
        memcpy(entry.payload, msg->payload, copy_sz);
    }

    int fd = open(dlq->dlq_file_path, O_CREAT | O_WRONLY | O_APPEND | O_BINARY, 0644);
    if (fd < 0) {
        pthread_mutex_unlock(&dlq->lock);
        return -1;
    }

    ssize_t w = write(fd, &entry, sizeof(entry));
    if (w == sizeof(entry)) {
        fsync(fd);
        dlq->total_dead_messages++;
        close(fd);
        pthread_mutex_unlock(&dlq->lock);
        return 0;
    }

    close(fd);
    pthread_mutex_unlock(&dlq->lock);
    return -1;
}

int dlq_inspect(dlq_manager_t *dlq, void (*callback)(const dlq_entry_t *entry)) {
    if (!dlq || !callback) return -1;
    pthread_mutex_lock(&dlq->lock);

    int rfd = open(dlq->dlq_file_path, O_RDONLY | O_BINARY);
    if (rfd < 0) {
        pthread_mutex_unlock(&dlq->lock);
        return -1;
    }

    dlq_entry_t entry;
    int count = 0;
    while (read(rfd, &entry, sizeof(entry)) == (ssize_t)sizeof(entry)) {
        callback(&entry);
        count++;
    }

    close(rfd);
    pthread_mutex_unlock(&dlq->lock);
    return count;
}

void dlq_close(dlq_manager_t *dlq) {
    if (!dlq) return;
    pthread_mutex_lock(&dlq->lock);
    if (dlq->fd >= 0) {
        close(dlq->fd);
        dlq->fd = -1;
    }
    pthread_mutex_unlock(&dlq->lock);
    pthread_mutex_destroy(&dlq->lock);
    free(dlq);
}
