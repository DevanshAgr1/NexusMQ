/**
 * @file client.h
 * @brief High-performance C client library for NexusMQ.
 *
 * Supports dual connection modes:
 *  1. Shared Memory Mode: Zero-copy kernel bypass for local high-throughput IPC.
 *  2. TCP / Unix Socket Mode: Networked messaging for distributed producers/consumers.
 */

#pragma once

#include "nexusmq.h"
#include <stdbool.h>

typedef enum {
    NMQ_CLIENT_MODE_SHM = 1,
    NMQ_CLIENT_MODE_TCP = 2,
    NMQ_CLIENT_MODE_UNIX = 3
} nmq_client_mode_t;

typedef struct nmq_client nmq_client_t;

typedef void (*nmq_message_callback_fn)(const Message_t *msg, void *user_data);

nmq_client_t *nmq_client_create(void);

/* Connect via POSIX Shared Memory */
int nmq_connect_shm(nmq_client_t *cli, const char *shm_name);

/* Connect via Network TCP socket */
int nmq_connect_tcp(nmq_client_t *cli, const char *host, uint16_t port);

/* Connect via Unix Domain Socket */
int nmq_connect_unix(nmq_client_t *cli, const char *path);

/* Publish a message */
int nmq_publish(nmq_client_t *cli,
                const char *topic,
                const void *payload,
                uint32_t payload_len,
                MessagePriority priority,
                uint32_t ttl_seconds);

/* Synchronous receive with timeout */
int nmq_receive(nmq_client_t *cli, Message_t *out_msg, int timeout_ms);

/* Close connection and cleanup */
void nmq_client_destroy(nmq_client_t *cli);
