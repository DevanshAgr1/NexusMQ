/**
 * @file broker_main.c
 * @brief NexusMQ Broker Daemon — Core entry point.
 *
 * Integrates:
 *   - POSIX Shared Memory Ring Buffer (/dev/shm/nexusmq_shm)
 *   - Multithreaded Worker Pool (POSIX pthreads)
 *   - Multi-Level Priority Scheduler with Aging
 *   - Write-Ahead Log (WAL) Crash Recovery Engine
 *   - epoll Edge-Triggered TCP & Unix Socket Network Gateway
 *   - Dead-Letter Queue (DLQ) & Message TTL Expiration
 */

#include "nexusmq.h"
#include "../network/server.h"
#include "../network/protocol.h"
#include "../network/topic_manager.h"
#include "../network/auth.h"
#include "../core/dlq.h"
#include "../monitor/metrics.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <signal.h>
#if defined(_WIN32) || defined(_WIN64)
#include "win_compat.h"
#else
#include <sys/resource.h>
#include <arpa/inet.h>
#include <endian.h>
#include <sys/mman.h>
#endif

#define SHM_SEGMENT_NAME "/nexusmq_shm"

static nmq_server_t     *g_server = NULL;
static ShmSegment        g_shm_seg;
static RingBuffer       *g_ring_buffer = NULL;
static WAL              *g_wal = NULL;
static dlq_manager_t    *g_dlq = NULL;
static topic_manager_t  *g_topic_mgr = NULL;
static auth_manager_t   *g_auth_mgr = NULL;
static ThreadPool       *g_pool = NULL;
static PriorityScheduler *g_scheduler = NULL;
static nmq_metrics_t     g_metrics;

static volatile bool g_shutdown_requested = false;

static void print_banner(uint16_t tcp_port, const char *unix_sock) {
    printf("\033[1;36m");
    printf("========================================================================\n");
    printf("   _  __                     __  _______ \n");
    printf("  / |/ /__ __ _____ __ _____/  |/  / __ \\\n");
    printf(" /    / -_) \\ \\ / // (_-<___/ /|_/ / /_/ /\n");
    printf("/_/|_/\\__//_\\_\\\\_,_/___/  /_/  /_/\\___\\_\\\n");
    printf("       Distributed Message Queue Daemon v%s\n", NEXUSMQ_VERSION_STRING);
    printf("========================================================================\n");
    printf("\033[0m");
    printf("\033[1;32m[✓] Operating System Primitives Initialized:\033[0m\n");
    printf("    • IPC Shared Memory:  %s (%lu KB mapped)\n", SHM_SEGMENT_NAME, sizeof(RingBuffer) / 1024);
    printf("    • Process Sync:       PTHREAD_PROCESS_SHARED Mutex + Counting Semaphores\n");
    printf("    • CPU Scheduling:     4-Level Dynamic Priority Scheduler with Aging\n");
    printf("    • Thread Concurrency: POSIX Worker Pool (8 Pre-allocated Worker Threads)\n");
    printf("    • Storage / Durability: Write-Ahead Log (WAL) with fsync at ./nexusmq_wal.log\n");
    printf("    • Fault-Tolerance:    Dead-Letter Queue (DLQ) at ./nexusmq_dlq.dat\n\n");
    printf("\033[1;34m[✓] Network Gateway Initialized:\033[0m\n");
    printf("    • TCP Socket Server:  0.0.0.0:%u (epoll edge-triggered)\n", tcp_port);
    printf("    • Unix Domain Socket: %s\n", unix_sock);
    printf("    • Wire Protocol:      NMQ Binary Protocol v1 (22-byte header)\n");
    printf("========================================================================\n");
    printf("\033[1;33m[NexusMQ Daemon is Ready to Accept Connections & IPC Messages]\033[0m\n\n");
    fflush(stdout);
}

static void send_wire_frame(nmq_connection_t *conn, nmq_msg_type_t type, uint8_t flags,
                            uint64_t msg_id, const void *payload, uint32_t payload_len) {
    if (!conn) return;
    nmq_frame_t resp;
    memset(&resp, 0, sizeof(resp));
    protocol_create_header(&resp.header, type, flags, payload_len, msg_id);
    resp.payload = (uint8_t *)payload;
    resp.payload_cap = payload_len;

    uint8_t *wire = NULL;
    size_t wire_len = 0;
    if (protocol_encode(&resp, &wire, &wire_len) == NMQ_PROTO_OK && wire) {
        conn_send(conn, wire, wire_len);
        free(wire);
    }
}

static void on_network_message(nmq_connection_t *conn, const uint8_t *data, size_t len, void *user_data) {
    (void)user_data;
    if (!conn || !data || len < NMQ_HEADER_SIZE) return;

    nmq_frame_t frame;
    memset(&frame, 0, sizeof(frame));
    nmq_proto_status_t st = protocol_decode(data, len, &frame);

    if (st == NMQ_PROTO_ERR_CHECKSUM) {
        nmq_header_t raw_hdr;
        memset(&raw_hdr, 0, sizeof(raw_hdr));
        protocol_decode_header(data, &raw_hdr);
        uint64_t mid = be64toh(raw_hdr.msg_id);
        LOG_WARN("CRC32 checksum mismatch on frame msg_id=%lu from %s -> quarantining to DLQ",
                 (unsigned long)mid, conn->remote_addr);

        Message_t bad_msg;
        memset(&bad_msg, 0, sizeof(bad_msg));
        bad_msg.msg_id = mid;
        bad_msg.sender_pid = getpid();
        snprintf(bad_msg.topic, sizeof(bad_msg.topic), "corrupted/crc32");
        snprintf(bad_msg.payload, sizeof(bad_msg.payload),
                 "[CRC32 MISMATCH] Rejected frame from %s (rx_crc=0x%08lx)",
                 conn->remote_addr, (unsigned long)ntohl(raw_hdr.checksum));
        bad_msg.payload_len = (uint32_t)strlen(bad_msg.payload);
        clock_gettime(CLOCK_REALTIME, &bad_msg.timestamp);
        if (g_dlq) {
            dlq_push(g_dlq, &bad_msg, DLQ_REASON_CORRUPTED);
            metrics_inc_dlq(&g_metrics);
        }
        send_wire_frame(conn, NMQ_MSG_NACK, 0, mid, NULL, 0);
        return;
    }

    if (st != NMQ_PROTO_OK) {
        send_wire_frame(conn, NMQ_MSG_NACK, 0, 0, NULL, 0);
        return;
    }

    uint64_t msg_id = be64toh(frame.header.msg_id);
    uint32_t plen   = ntohl(frame.header.payload_len);
    uint8_t  flags  = frame.header.flags;

    if (frame.header.msg_type == NMQ_MSG_PUBLISH) {
        Message_t msg;
        memset(&msg, 0, sizeof(msg));
        msg.msg_id = msg_id;
        msg.sender_pid = getpid();
        msg.priority = (flags & NMQ_FLAG_PRIORITY_CRITICAL) ? MSG_PRIORITY_CRITICAL :
                       (flags & NMQ_FLAG_PRIORITY_HIGH)     ? MSG_PRIORITY_HIGH : MSG_PRIORITY_MEDIUM;
        clock_gettime(CLOCK_REALTIME, &msg.timestamp);
        msg.msg_type = MSG_TYPE_PUBLISH;

        if ((flags & NMQ_FLAG_HAS_TOPIC) && frame.payload && plen > 0) {
            size_t tlen = strnlen((const char *)frame.payload, plen);
            size_t copy_tlen = tlen < sizeof(msg.topic) - 1 ? tlen : sizeof(msg.topic) - 1;
            memcpy(msg.topic, frame.payload, copy_tlen);
            msg.topic[copy_tlen] = '\0';

            if (tlen + 1 < plen) {
                uint32_t body_len = plen - (uint32_t)(tlen + 1);
                msg.payload_len = body_len >= sizeof(msg.payload) ? sizeof(msg.payload) - 1 : body_len;
                memcpy(msg.payload, frame.payload + tlen + 1, msg.payload_len);
                msg.payload[msg.payload_len] = '\0';
            }
        } else {
            strncpy(msg.topic, "tcp/inbound", sizeof(msg.topic) - 1);
            msg.payload_len = plen >= sizeof(msg.payload) ? sizeof(msg.payload) - 1 : plen;
            if (msg.payload_len > 0 && frame.payload) {
                memcpy(msg.payload, frame.payload, msg.payload_len);
                msg.payload[msg.payload_len] = '\0';
            }
        }
        msg.checksum = protocol_crc32((const uint8_t *)msg.payload, msg.payload_len);

        if (msg.msg_id == 0 && g_ring_buffer) {
            msg.msg_id = ++g_ring_buffer->sequence_number;
        }

        if (g_wal) {
            wal_append(g_wal, WAL_RECORD_ENQUEUE, msg.msg_id, &msg, sizeof(msg));
            metrics_record_wal(&g_metrics, sizeof(msg));
        }

        if (g_ring_buffer) {
            ring_buffer_enqueue(g_ring_buffer, &msg);
            metrics_inc_enqueued(&g_metrics, msg.priority);
        }
        send_wire_frame(conn, NMQ_MSG_ACK, 0, msg_id, NULL, 0);
    } else if (frame.header.msg_type == NMQ_MSG_PING) {
        const char *pong_txt = "PONG";
        send_wire_frame(conn, NMQ_MSG_PONG, 0, msg_id,
                        frame.payload && plen > 0 ? (const void *)frame.payload : (const void *)pong_txt,
                        frame.payload && plen > 0 ? plen : 4);
    } else if (frame.header.msg_type == NMQ_MSG_ADMIN || frame.header.msg_type == NMQ_MSG_SUBSCRIBE) {
        Message_t out_msg;
        memset(&out_msg, 0, sizeof(out_msg));
        if (g_ring_buffer && ring_buffer_dequeue(g_ring_buffer, &out_msg) == NMQ_OK) {
            if (g_wal) {
                wal_append(g_wal, WAL_RECORD_DEQUEUE, out_msg.msg_id, NULL, 0);
            }
            metrics_inc_dequeued(&g_metrics);
            size_t tlen = strnlen(out_msg.topic, sizeof(out_msg.topic));
            uint32_t body_len = out_msg.payload_len;
            if (body_len == 0 && out_msg.payload[0] != '\0') {
                body_len = (uint32_t)strlen(out_msg.payload);
            }
            size_t total_out = tlen + 1 + body_len;
            uint8_t *packed = (uint8_t *)malloc(total_out);
            if (packed) {
                memcpy(packed, out_msg.topic, tlen);
                packed[tlen] = '\0';
                if (body_len > 0) {
                    memcpy(packed + tlen + 1, out_msg.payload, body_len);
                }
                uint8_t out_flags = NMQ_FLAG_HAS_TOPIC;
                if (out_msg.priority == MSG_PRIORITY_CRITICAL) out_flags |= NMQ_FLAG_PRIORITY_CRITICAL;
                else if (out_msg.priority == MSG_PRIORITY_HIGH) out_flags |= NMQ_FLAG_PRIORITY_HIGH;
                send_wire_frame(conn, NMQ_MSG_PUBLISH, out_flags, out_msg.msg_id, packed, (uint32_t)total_out);
                free(packed);
            } else {
                send_wire_frame(conn, NMQ_MSG_NACK, 0, msg_id, NULL, 0);
            }
        } else {
            send_wire_frame(conn, NMQ_MSG_NACK, 0, msg_id, NULL, 0);
        }
    } else if (frame.header.msg_type == NMQ_MSG_HEARTBEAT) {
        send_wire_frame(conn, NMQ_MSG_ACK, 0, msg_id, NULL, 0);
    }

    nmq_frame_free(&frame);
}

static bool on_network_connect(nmq_connection_t *conn, void *user_data) {
    (void)user_data;
    LOG_INFO("New client connection from %s (fd=%d)", conn->remote_addr, conn->fd);
    return true;
}

static void on_network_disconnect(nmq_connection_t *conn, void *user_data) {
    (void)user_data;
    LOG_INFO("Client disconnected: %s (fd=%d)", conn->remote_addr, conn->fd);
    if (g_topic_mgr) {
        topic_unsubscribe_all(g_topic_mgr, conn);
    }
}

static void handle_signal(int sig) {
    LOG_INFO("Caught termination signal (%d), initiating graceful shutdown...", sig);
    g_shutdown_requested = true;
    if (g_server) {
        server_stop(g_server);
    }
}

int main(int argc, char *argv[]) {
    (void)argc;
    (void)argv;

    /* Increase open file limit for high concurrency */
    struct rlimit rl;
    if (getrlimit(RLIMIT_NOFILE, &rl) == 0) {
        rl.rlim_cur = rl.rlim_max;
        setrlimit(RLIMIT_NOFILE, &rl);
    }

    /* Install signals */
#if defined(_WIN32) || defined(_WIN64)
    win_sock_init();
    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);
#else
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_signal;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);
    signal(SIGPIPE, SIG_IGN);
#endif

    metrics_init(&g_metrics);

    /* 1. Initialize Shared Memory Segment (clean up stale segment if previous crash) */
    shm_unlink(SHM_SEGMENT_NAME);
    NmqStatus st = shm_segment_create(&g_shm_seg, SHM_SEGMENT_NAME, sizeof(RingBuffer));
    if (st != NMQ_OK) {
        LOG_FATAL("Failed to initialize POSIX shared memory segment '%s'", SHM_SEGMENT_NAME);
        return 1;
    }
    g_ring_buffer = (RingBuffer *)g_shm_seg.addr;
    ring_buffer_init(g_ring_buffer);

    /* 2. Initialize Scheduler */
    g_scheduler = scheduler_init();

    /* 3. Initialize Thread Pool */
    g_pool = threadpool_create(NEXUSMQ_DEFAULT_POOL_SIZE);

    /* 4. Initialize Dead-Letter Queue (DLQ) */
    g_dlq = dlq_init(".");

    /* 5. Initialize Pub/Sub Topic Trie and Auth */
    g_topic_mgr = topic_create();
    g_auth_mgr = auth_create();

    /* 6. Initialize WAL & Execute Crash Recovery + Compaction */
    g_wal = wal_open(".");
    if (g_wal) {
        wal_recover(g_wal, g_ring_buffer);
        wal_compact(g_wal);
    }

    /* 7. Initialize epoll Network Server */
    server_config_t cfg;
    server_config_default(&cfg);
    cfg.tcp_port = SERVER_DEFAULT_TCP_PORT;
    strncpy(cfg.unix_path, SERVER_UNIX_SOCK_PATH, sizeof(cfg.unix_path) - 1);
    cfg.enable_tcp = true;
#if defined(_WIN32) || defined(_WIN64)
    cfg.enable_unix = false;
#else
    cfg.enable_unix = true;
#endif

    g_server = server_create(&cfg);
    if (!g_server) {
        LOG_FATAL("Failed to create network server.");
        return 1;
    }

    server_set_callbacks(g_server,
                         on_network_connect,
                         on_network_disconnect,
                         on_network_message,
                         NULL);

    print_banner(cfg.tcp_port, cfg.unix_path);

    /* Enter event loop */
    server_start(g_server);

    /* Clean shutdown sequence */
    printf("\nShutting down NexusMQ broker daemon...\n");

    if (g_wal) {
        wal_checkpoint(g_wal);
        wal_close(g_wal);
    }

    if (g_dlq) {
        dlq_close(g_dlq);
    }

    if (g_pool) {
        threadpool_shutdown(g_pool, true);
    }

    if (g_server) {
        server_destroy(g_server);
    }

    if (g_topic_mgr) {
        topic_destroy(g_topic_mgr);
    }

    if (g_auth_mgr) {
        auth_destroy(g_auth_mgr);
    }

    if (g_scheduler) {
        scheduler_destroy(g_scheduler);
    }

    shm_segment_detach(&g_shm_seg);
    /* Keep shm intact or destroy based on preference */
    shm_segment_destroy(&g_shm_seg);

    printf("NexusMQ Daemon stopped cleanly.\n");
    return 0;
}
