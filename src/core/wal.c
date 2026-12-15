/**
 * @file wal.c
 * @brief Write-Ahead Log (WAL) implementation for crash recovery in NexusMQ.
 *
 * Implements persistent append-only logging on disk using POSIX system calls
 * (open, write, fsync, read, lseek). On startup or after abnormal crash (SIGKILL),
 * wal_recover() replays uncommitted enqueued messages back into the ring buffer.
 */

#include "wal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <dirent.h>
#include <errno.h>

#define WAL_DEFAULT_FILENAME "nexusmq_wal.log"
#define WAL_CHECKPOINT_FILENAME "nexusmq_checkpoint.dat"

struct WAL {
    char dir_path[512];
    char log_path[1024];
    char checkpoint_path[1024];
    int fd;
    uint64_t current_size;
    uint64_t last_checkpoint_msg_id;
    pthread_mutex_t lock;
};

WAL *wal_open(const char *directory) {
    if (!directory) directory = ".";

    WAL *wal = (WAL *)calloc(1, sizeof(WAL));
    if (!wal) return NULL;

    strncpy(wal->dir_path, directory, sizeof(wal->dir_path) - 1);
    snprintf(wal->log_path, sizeof(wal->log_path), "%s/%s", directory, WAL_DEFAULT_FILENAME);
    snprintf(wal->checkpoint_path, sizeof(wal->checkpoint_path), "%s/%s", directory, WAL_CHECKPOINT_FILENAME);

    pthread_mutex_init(&wal->lock, NULL);

    /* Ensure directory exists */
    struct stat st;
    if (stat(directory, &st) != 0) {
        mkdir(directory, 0755);
    }

#ifndef O_BINARY
#define O_BINARY 0
#endif

    wal->fd = open(wal->log_path, O_CREAT | O_RDWR | O_APPEND | O_BINARY, 0644);
    if (wal->fd < 0) {
        LOG_ERROR("Failed to open WAL file %s: %s", wal->log_path, strerror(errno));
        free(wal);
        return NULL;
    }

    /* Get current size */
    off_t sz = lseek(wal->fd, 0, SEEK_END);
    wal->current_size = (sz >= 0) ? (uint64_t)sz : 0;

    LOG_INFO("WAL initialized at %s (current size: %lu bytes)", wal->log_path, (unsigned long)wal->current_size);
    return wal;
}

NmqStatus wal_append(WAL *wal, WAL_RecordType type, uint64_t msg_id,
                     const void *data, uint32_t data_len) {
    if (!wal || wal->fd < 0) return NMQ_ERR_INVAL;

    pthread_mutex_lock(&wal->lock);

    WAL_RecordHeader hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic = NEXUSMQ_WAL_MAGIC;
    hdr.version = 1;
    hdr.record_type = (uint8_t)type;
    hdr.msg_id = msg_id;
    clock_gettime(CLOCK_REALTIME, &hdr.timestamp);
    hdr.data_len = data_len;

    /* Compute CRC: over header and data */
    uint32_t crc = nmq_crc32(&hdr, sizeof(hdr));
    if (data && data_len > 0) {
        /* Rolling update or combine */
        uint32_t data_crc = nmq_crc32(data, data_len);
        crc ^= data_crc;
    }

    /* Write Header */
    ssize_t written = write(wal->fd, &hdr, sizeof(hdr));
    if (written != (ssize_t)sizeof(hdr)) {
        LOG_ERROR("WAL header write failed: %s", strerror(errno));
        pthread_mutex_unlock(&wal->lock);
        return NMQ_ERR_IO;
    }

    /* Write Data payload if present */
    if (data && data_len > 0) {
        written = write(wal->fd, data, data_len);
        if (written != (ssize_t)data_len) {
            LOG_ERROR("WAL payload write failed: %s", strerror(errno));
            pthread_mutex_unlock(&wal->lock);
            return NMQ_ERR_IO;
        }
    }

    /* Write CRC-32 trailer */
    written = write(wal->fd, &crc, sizeof(crc));
    if (written != (ssize_t)sizeof(crc)) {
        LOG_ERROR("WAL crc write failed: %s", strerror(errno));
        pthread_mutex_unlock(&wal->lock);
        return NMQ_ERR_IO;
    }

    /* fsync to ensure durability guarantees across hardware/kernel crash */
    if (fsync(wal->fd) != 0) {
        LOG_WARN("WAL fsync warning: %s", strerror(errno));
    }

    wal->current_size += sizeof(hdr) + data_len + sizeof(crc);

    pthread_mutex_unlock(&wal->lock);
    return NMQ_OK;
}

NmqStatus wal_checkpoint(WAL *wal) {
    if (!wal) return NMQ_ERR_INVAL;

    pthread_mutex_lock(&wal->lock);

    int cp_fd = open(wal->checkpoint_path, O_CREAT | O_WRONLY | O_TRUNC, 0644);
    if (cp_fd < 0) {
        pthread_mutex_unlock(&wal->lock);
        return NMQ_ERR_IO;
    }

    /* Write checkpoint record */
    ssize_t w = write(cp_fd, &wal->last_checkpoint_msg_id, sizeof(wal->last_checkpoint_msg_id));
    if (w != (ssize_t)sizeof(wal->last_checkpoint_msg_id)) {
        LOG_ERROR("WAL checkpoint write failed: %s", strerror(errno));
        close(cp_fd);
        pthread_mutex_unlock(&wal->lock);
        return NMQ_ERR_IO;
    }
    fsync(cp_fd);
    close(cp_fd);

    pthread_mutex_unlock(&wal->lock);
    LOG_INFO("Checkpoint saved at msg_id=%lu", (unsigned long)wal->last_checkpoint_msg_id);
    return NMQ_OK;
}

typedef struct {
    Message_t msg;
    bool      acked;
} WalPendingEntry;

static NmqStatus _wal_write_record(int fd, WAL_RecordType type, uint64_t msg_id,
                                   const void *data, uint32_t data_len,
                                   uint64_t *bytes_written) {
    WAL_RecordHeader hdr;
    memset(&hdr, 0, sizeof(hdr));
    hdr.magic = NEXUSMQ_WAL_MAGIC;
    hdr.version = 1;
    hdr.record_type = (uint8_t)type;
    hdr.msg_id = msg_id;
    clock_gettime(CLOCK_REALTIME, &hdr.timestamp);
    hdr.data_len = data_len;

    uint32_t crc = nmq_crc32(&hdr, sizeof(hdr));
    if (data && data_len > 0) {
        crc ^= nmq_crc32(data, data_len);
    }

    if (write(fd, &hdr, sizeof(hdr)) != (ssize_t)sizeof(hdr)) return NMQ_ERR_IO;
    if (data && data_len > 0) {
        if (write(fd, data, data_len) != (ssize_t)data_len) return NMQ_ERR_IO;
    }
    if (write(fd, &crc, sizeof(crc)) != (ssize_t)sizeof(crc)) return NMQ_ERR_IO;

    if (bytes_written) {
        *bytes_written += sizeof(hdr) + data_len + sizeof(crc);
    }
    return NMQ_OK;
}

static NmqStatus _wal_scan_unconsumed(const char *log_path,
                                      Message_t **out_msgs,
                                      size_t *out_count,
                                      uint64_t *out_max_id) {
    *out_msgs = NULL;
    *out_count = 0;
    if (out_max_id) *out_max_id = 0;

    int rfd = open(log_path, O_RDONLY | O_BINARY);
    if (rfd < 0) {
        return NMQ_OK; /* No WAL yet */
    }

    size_t cap = 64;
    size_t len = 0;
    WalPendingEntry *entries = (WalPendingEntry *)calloc(cap, sizeof(WalPendingEntry));
    if (!entries) {
        close(rfd);
        return NMQ_ERR_NOMEM;
    }

    while (1) {
        WAL_RecordHeader hdr;
        ssize_t r = read(rfd, &hdr, sizeof(hdr));
        if (r == 0) break; /* EOF */
        if (r != (ssize_t)sizeof(hdr)) {
            LOG_WARN("Partial record header encountered during WAL scan, stopping.");
            break;
        }
        if (hdr.magic != NEXUSMQ_WAL_MAGIC) {
            LOG_ERROR("Invalid WAL magic: 0x%08X (corrupted log)", hdr.magic);
            break;
        }

        uint8_t *payload = NULL;
        if (hdr.data_len > 0) {
            payload = (uint8_t *)malloc(hdr.data_len);
            if (!payload) break;
            if (read(rfd, payload, hdr.data_len) != (ssize_t)hdr.data_len) {
                free(payload);
                break;
            }
        }

        uint32_t expected_crc = 0;
        if (read(rfd, &expected_crc, sizeof(expected_crc)) != (ssize_t)sizeof(expected_crc)) {
            if (payload) free(payload);
            break;
        }

        uint32_t calc_crc = nmq_crc32(&hdr, sizeof(hdr));
        if (payload && hdr.data_len > 0) {
            calc_crc ^= nmq_crc32(payload, hdr.data_len);
        }
        if (calc_crc != expected_crc) {
            LOG_WARN("CRC mismatch for msg_id=%lu (stored: %u, calc: %u)",
                     (unsigned long)hdr.msg_id, expected_crc, calc_crc);
            if (payload) free(payload);
            break;
        }

        if (out_max_id && hdr.msg_id > *out_max_id) {
            *out_max_id = hdr.msg_id;
        }

        if (hdr.record_type == WAL_RECORD_ENQUEUE && payload && hdr.data_len == sizeof(Message_t)) {
            if (len == cap) {
                size_t new_cap = cap * 2;
                WalPendingEntry *tmp = (WalPendingEntry *)realloc(entries, new_cap * sizeof(WalPendingEntry));
                if (!tmp) {
                    free(payload);
                    break;
                }
                entries = tmp;
                cap = new_cap;
            }
            memcpy(&entries[len].msg, payload, sizeof(Message_t));
            entries[len].acked = false;
            len++;
        } else if (hdr.record_type == WAL_RECORD_DEQUEUE) {
            for (size_t i = 0; i < len; i++) {
                if (!entries[i].acked && entries[i].msg.msg_id == hdr.msg_id) {
                    entries[i].acked = true;
                    break;
                }
            }
        }

        if (payload) free(payload);
    }

    close(rfd);

    size_t unacked = 0;
    for (size_t i = 0; i < len; i++) {
        if (!entries[i].acked) unacked++;
    }

    if (unacked > 0) {
        Message_t *res = (Message_t *)malloc(unacked * sizeof(Message_t));
        if (!res) {
            free(entries);
            return NMQ_ERR_NOMEM;
        }
        size_t j = 0;
        for (size_t i = 0; i < len; i++) {
            if (!entries[i].acked) {
                res[j++] = entries[i].msg;
            }
        }
        *out_msgs = res;
        *out_count = unacked;
    }

    free(entries);
    return NMQ_OK;
}

NmqStatus wal_recover(WAL *wal, RingBuffer *rb) {
    if (!wal || !rb) return NMQ_ERR_INVAL;

    pthread_mutex_lock(&wal->lock);

    LOG_INFO("Initiating WAL recovery scan from %s...", wal->log_path);

    Message_t *msgs = NULL;
    size_t count = 0;
    uint64_t max_id = 0;
    NmqStatus st = _wal_scan_unconsumed(wal->log_path, &msgs, &count, &max_id);
    if (st != NMQ_OK) {
        pthread_mutex_unlock(&wal->lock);
        return st;
    }

    for (size_t i = 0; i < count; i++) {
        ring_buffer_enqueue(rb, &msgs[i]);
    }
    if (max_id > wal->last_checkpoint_msg_id) {
        wal->last_checkpoint_msg_id = max_id;
    }

    free(msgs);
    pthread_mutex_unlock(&wal->lock);

    LOG_INFO("WAL recovery complete: successfully restored %lu unconsumed messages into ring buffer.",
             (unsigned long)count);
    return NMQ_OK;
}

NmqStatus wal_compact(WAL *wal) {
    if (!wal) return NMQ_ERR_INVAL;

    pthread_mutex_lock(&wal->lock);

    Message_t *msgs = NULL;
    size_t count = 0;
    NmqStatus st = _wal_scan_unconsumed(wal->log_path, &msgs, &count, NULL);
    if (st != NMQ_OK) {
        pthread_mutex_unlock(&wal->lock);
        return st;
    }

    char tmp_path[1040];
    snprintf(tmp_path, sizeof(tmp_path), "%s.tmp", wal->log_path);

    int tfd = open(tmp_path, O_CREAT | O_WRONLY | O_TRUNC | O_BINARY, 0644);
    if (tfd < 0) {
        free(msgs);
        pthread_mutex_unlock(&wal->lock);
        return NMQ_ERR_IO;
    }

    uint64_t new_size = 0;
    for (size_t i = 0; i < count; i++) {
        if (_wal_write_record(tfd, WAL_RECORD_ENQUEUE, msgs[i].msg_id,
                              &msgs[i], sizeof(Message_t), &new_size) != NMQ_OK) {
            close(tfd);
            remove(tmp_path);
            free(msgs);
            pthread_mutex_unlock(&wal->lock);
            return NMQ_ERR_IO;
        }
    }

    fsync(tfd);
    close(tfd);
    free(msgs);

    if (wal->fd >= 0) {
        close(wal->fd);
        wal->fd = -1;
    }

    remove(wal->log_path);
    if (rename(tmp_path, wal->log_path) != 0) {
        LOG_ERROR("WAL compaction rename failed: %s", strerror(errno));
        wal->fd = open(wal->log_path, O_CREAT | O_RDWR | O_APPEND | O_BINARY, 0644);
        pthread_mutex_unlock(&wal->lock);
        return NMQ_ERR_IO;
    }

    wal->fd = open(wal->log_path, O_CREAT | O_RDWR | O_APPEND | O_BINARY, 0644);
    wal->current_size = new_size;

    pthread_mutex_unlock(&wal->lock);
    LOG_INFO("WAL compaction complete: retained %lu unconsumed messages (%lu bytes).",
             (unsigned long)count, (unsigned long)new_size);
    return NMQ_OK;
}

NmqStatus wal_close(WAL *wal) {
    if (!wal) return NMQ_OK;
    pthread_mutex_lock(&wal->lock);
    if (wal->fd >= 0) {
        fsync(wal->fd);
        close(wal->fd);
        wal->fd = -1;
    }
    pthread_mutex_unlock(&wal->lock);
    pthread_mutex_destroy(&wal->lock);
    free(wal);
    return NMQ_OK;
}
