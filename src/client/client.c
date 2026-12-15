/**
 * @file client.c
 * @brief NexusMQ client library implementation.
 */

#include "client.h"
#include "../network/protocol.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#if defined(_WIN32) || defined(_WIN64)
#include "win_compat.h"
#define close(s) closesocket(s)
#define write(s, b, l) send((SOCKET)(s), (const char *)(b), (int)(l), 0)
#define read(s, b, l) recv((SOCKET)(s), (char *)(b), (int)(l), 0)
#else
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>
#include <endian.h>
#include <sys/un.h>
#include <sys/mman.h>
#include <poll.h>
#endif

struct nmq_client {
    nmq_client_mode_t mode;
    int socket_fd;
    ShmSegment shm;
    RingBuffer *rb;
    uint64_t next_msg_id;
    pid_t pid;
};

nmq_client_t *nmq_client_create(void) {
    nmq_client_t *cli = (nmq_client_t *)calloc(1, sizeof(nmq_client_t));
    if (!cli) return NULL;
    cli->socket_fd = -1;
    cli->pid = getpid();
    cli->next_msg_id = 1;
    return cli;
}

int nmq_connect_shm(nmq_client_t *cli, const char *shm_name) {
    if (!cli || !shm_name) return -1;
    cli->mode = NMQ_CLIENT_MODE_SHM;
    if (shm_segment_attach(&cli->shm, shm_name, sizeof(RingBuffer)) != NMQ_OK) {
        return -1;
    }
    cli->rb = (RingBuffer *)cli->shm.addr;
    return 0;
}

int nmq_connect_tcp(nmq_client_t *cli, const char *host, uint16_t port) {
    if (!cli || !host) return -1;
#if defined(_WIN32) || defined(_WIN64)
    win_sock_init();
#endif
    cli->mode = NMQ_CLIENT_MODE_TCP;
    cli->socket_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (cli->socket_fd < 0) return -1;

    struct sockaddr_in sin;
    memset(&sin, 0, sizeof(sin));
    sin.sin_family = AF_INET;
    sin.sin_port = htons(port);
    inet_pton(AF_INET, host, &sin.sin_addr);

    if (connect(cli->socket_fd, (struct sockaddr *)&sin, sizeof(sin)) < 0) {
        close(cli->socket_fd);
        cli->socket_fd = -1;
        return -1;
    }
    return 0;
}

int nmq_connect_unix(nmq_client_t *cli, const char *path) {
#if defined(_WIN32) || defined(_WIN64)
    (void)cli;
    (void)path;
    return -1;
#else
    if (!cli || !path) return -1;
    cli->mode = NMQ_CLIENT_MODE_UNIX;
    cli->socket_fd = socket(AF_UNIX, SOCK_STREAM, 0);
    if (cli->socket_fd < 0) return -1;

    struct sockaddr_un sun;
    memset(&sun, 0, sizeof(sun));
    sun.sun_family = AF_UNIX;
    strncpy(sun.sun_path, path, sizeof(sun.sun_path) - 1);

    if (connect(cli->socket_fd, (struct sockaddr *)&sun, sizeof(sun)) < 0) {
        close(cli->socket_fd);
        cli->socket_fd = -1;
        return -1;
    }
    return 0;
#endif
}

static int sock_write_all(int fd, const uint8_t *buf, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        ssize_t n = write(fd, buf + sent, len - sent);
        if (n <= 0) return -1;
        sent += (size_t)n;
    }
    return 0;
}

static int sock_wait_readable(int fd, int timeout_ms) {
#if defined(_WIN32) || defined(_WIN64)
    WSAPOLLFD pfd;
    pfd.fd = (SOCKET)fd;
    pfd.events = POLLIN | POLLRDNORM;
    pfd.revents = 0;
    int rc = WSAPoll(&pfd, 1, timeout_ms);
    if (rc <= 0) return -1;
    if (pfd.revents & (POLLERR | POLLNVAL)) return -1;
    return 0;
#else
    struct pollfd pfd;
    pfd.fd = fd;
    pfd.events = POLLIN;
    pfd.revents = 0;
    int rc = poll(&pfd, 1, timeout_ms);
    if (rc <= 0) return -1;
    return 0;
#endif
}

static int sock_read_exact(int fd, uint8_t *buf, size_t len, int timeout_ms) {
    size_t got = 0;
    while (got < len) {
        if (sock_wait_readable(fd, timeout_ms) != 0) return -1;
        ssize_t n = read(fd, buf + got, len - got);
        if (n <= 0) return -1;
        got += (size_t)n;
    }
    return 0;
}

static int sock_recv_frame(int fd, nmq_frame_t *out_frame, int timeout_ms) {
    uint8_t hdr_bytes[NMQ_HEADER_SIZE];
    if (sock_read_exact(fd, hdr_bytes, NMQ_HEADER_SIZE, timeout_ms) != 0) return -1;

    nmq_header_t hdr;
    if (protocol_decode_header(hdr_bytes, &hdr) != 0) return -1;
    uint32_t plen = ntohl(hdr.payload_len);
    if (plen > NMQ_MAX_PAYLOAD) return -1;

    uint8_t *raw = (uint8_t *)malloc(NMQ_HEADER_SIZE + plen);
    if (!raw) return -1;
    memcpy(raw, hdr_bytes, NMQ_HEADER_SIZE);
    if (plen > 0) {
        if (sock_read_exact(fd, raw + NMQ_HEADER_SIZE, plen, timeout_ms) != 0) {
            free(raw);
            return -1;
        }
    }

    nmq_proto_status_t st = protocol_decode(raw, NMQ_HEADER_SIZE + plen, out_frame);
    free(raw);
    return (st == NMQ_PROTO_OK) ? 0 : -1;
}

int nmq_publish(nmq_client_t *cli,
                const char *topic,
                const void *payload,
                uint32_t payload_len,
                MessagePriority priority,
                uint32_t ttl_seconds) {
    if (!cli || !topic || !payload) return -1;

    Message_t msg;
    memset(&msg, 0, sizeof(msg));
    msg.msg_id = cli->next_msg_id++;
    msg.sender_pid = cli->pid;
    msg.priority = priority;
    strncpy(msg.topic, topic, sizeof(msg.topic) - 1);
    msg.payload_len = payload_len > NEXUSMQ_MAX_PAYLOAD_SIZE ? NEXUSMQ_MAX_PAYLOAD_SIZE : payload_len;
    memcpy(msg.payload, payload, msg.payload_len);
    clock_gettime(CLOCK_REALTIME, &msg.timestamp);
    msg.ttl_seconds = ttl_seconds;
    msg.msg_type = MSG_TYPE_PUBLISH;
    msg.checksum = nmq_crc32(msg.payload, msg.payload_len);

    if (cli->mode == NMQ_CLIENT_MODE_SHM && cli->rb) {
        return (ring_buffer_enqueue(cli->rb, &msg) == NMQ_OK) ? 0 : -1;
    } else if (cli->socket_fd >= 0) {
        /* Pack <topic>\0<payload> and encode full wire frame with CRC32 */
        uint8_t flags = NMQ_FLAG_HAS_TOPIC;
        if (priority == MSG_PRIORITY_CRITICAL) flags |= NMQ_FLAG_PRIORITY_CRITICAL;
        else if (priority == MSG_PRIORITY_HIGH) flags |= NMQ_FLAG_PRIORITY_HIGH;

        size_t tlen = strlen(msg.topic);
        size_t wire_plen = tlen + 1 + msg.payload_len;
        uint8_t *wire_payload = (uint8_t *)malloc(wire_plen);
        if (!wire_payload) return -1;
        memcpy(wire_payload, msg.topic, tlen);
        wire_payload[tlen] = '\0';
        memcpy(wire_payload + tlen + 1, msg.payload, msg.payload_len);

        nmq_frame_t frame;
        memset(&frame, 0, sizeof(frame));
        protocol_create_header(&frame.header, NMQ_MSG_PUBLISH, flags, (uint32_t)wire_plen, msg.msg_id);
        frame.payload = wire_payload;
        frame.payload_cap = wire_plen;

        uint8_t *wire_buf = NULL;
        size_t wire_len = 0;
        if (protocol_encode(&frame, &wire_buf, &wire_len) != NMQ_PROTO_OK) {
            free(wire_payload);
            return -1;
        }
        free(wire_payload);

        int wr = sock_write_all(cli->socket_fd, wire_buf, wire_len);
        free(wire_buf);
        if (wr != 0) return -1;

        /* Wait for broker ACK confirming WAL + ring buffer persistence */
        nmq_frame_t ack_frame;
        memset(&ack_frame, 0, sizeof(ack_frame));
        if (sock_recv_frame(cli->socket_fd, &ack_frame, 2000) == 0) {
            uint8_t rtype = ack_frame.header.msg_type;
            nmq_frame_free(&ack_frame);
            return (rtype == NMQ_MSG_ACK) ? 0 : -1;
        }
        return -1;
    }

    return -1;
}

int nmq_receive(nmq_client_t *cli, Message_t *out_msg, int timeout_ms) {
    if (!cli || !out_msg) return -1;
    if (timeout_ms <= 0) timeout_ms = 1000;

    if (cli->mode == NMQ_CLIENT_MODE_SHM && cli->rb) {
        return (ring_buffer_dequeue(cli->rb, out_msg) == NMQ_OK) ? 0 : -1;
    } else if (cli->socket_fd >= 0) {
        const char pull_cmd[] = "PULL";
        nmq_frame_t req;
        memset(&req, 0, sizeof(req));
        protocol_create_header(&req.header, NMQ_MSG_ADMIN, 0, sizeof(pull_cmd) - 1, cli->next_msg_id++);
        req.payload = (uint8_t *)pull_cmd;
        req.payload_cap = sizeof(pull_cmd) - 1;

        uint8_t *wire_buf = NULL;
        size_t wire_len = 0;
        if (protocol_encode(&req, &wire_buf, &wire_len) != NMQ_PROTO_OK) return -1;
        int wr = sock_write_all(cli->socket_fd, wire_buf, wire_len);
        free(wire_buf);
        if (wr != 0) return -1;

        nmq_frame_t resp;
        memset(&resp, 0, sizeof(resp));
        if (sock_recv_frame(cli->socket_fd, &resp, timeout_ms) != 0) return -1;

        if (resp.header.msg_type != NMQ_MSG_PUBLISH) {
            nmq_frame_free(&resp);
            return -1;
        }

        memset(out_msg, 0, sizeof(*out_msg));
        out_msg->msg_id = be64toh(resp.header.msg_id);
        out_msg->sender_pid = cli->pid;
        out_msg->priority = (resp.header.flags & NMQ_FLAG_PRIORITY_CRITICAL) ? MSG_PRIORITY_CRITICAL :
                            (resp.header.flags & NMQ_FLAG_PRIORITY_HIGH)     ? MSG_PRIORITY_HIGH : MSG_PRIORITY_MEDIUM;

        uint32_t plen = ntohl(resp.header.payload_len);
        if ((resp.header.flags & NMQ_FLAG_HAS_TOPIC) && resp.payload && plen > 0) {
            size_t tlen = strnlen((const char *)resp.payload, plen);
            size_t copy_tlen = tlen < sizeof(out_msg->topic) - 1 ? tlen : sizeof(out_msg->topic) - 1;
            memcpy(out_msg->topic, resp.payload, copy_tlen);
            out_msg->topic[copy_tlen] = '\0';

            if (tlen + 1 < plen) {
                uint32_t blen = plen - (uint32_t)(tlen + 1);
                out_msg->payload_len = blen >= sizeof(out_msg->payload) ? sizeof(out_msg->payload) - 1 : blen;
                memcpy(out_msg->payload, resp.payload + tlen + 1, out_msg->payload_len);
                out_msg->payload[out_msg->payload_len] = '\0';
            }
        } else {
            strncpy(out_msg->topic, "tcp/stream", sizeof(out_msg->topic) - 1);
            out_msg->payload_len = plen >= sizeof(out_msg->payload) ? sizeof(out_msg->payload) - 1 : plen;
            if (out_msg->payload_len > 0 && resp.payload) {
                memcpy(out_msg->payload, resp.payload, out_msg->payload_len);
                out_msg->payload[out_msg->payload_len] = '\0';
            }
        }
        nmq_frame_free(&resp);
        return 0;
    }

    return -1;
}

void nmq_client_destroy(nmq_client_t *cli) {
    if (!cli) return;
    if (cli->socket_fd >= 0) {
        close(cli->socket_fd);
    }
    if (cli->mode == NMQ_CLIENT_MODE_SHM) {
        shm_segment_detach(&cli->shm);
    }
    free(cli);
}
