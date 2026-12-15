/**
 * @file connection.c
 * @brief Connection lifecycle management for NexusMQ.
 *
 * Each connection wraps a non-blocking socket with:
 *   - A state machine for tracking the authentication/subscription lifecycle.
 *   - Circular read/write buffers so the event loop can accumulate partial
 *     frames without extra allocation.
 *   - Heartbeat tracking to detect dead peers.
 */

#include "connection.h"

#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <stdio.h>

#if defined(_WIN32) || defined(_WIN64)
#include "win_compat.h"
#define close(s) closesocket(s)
static inline ssize_t win_conn_recv(int fd, void *buf, size_t len, int flags) {
    int r = recv((SOCKET)fd, (char *)buf, (int)len, flags);
    if (r < 0) {
        int wsa = WSAGetLastError();
        if (wsa == WSAEWOULDBLOCK) errno = EAGAIN;
        else if (wsa == WSAEINTR) errno = EINTR;
        else errno = EIO;
    }
    return r;
}
static inline ssize_t win_conn_send(int fd, const void *buf, size_t len, int flags) {
    int r = send((SOCKET)fd, (const char *)buf, (int)len, flags);
    if (r < 0) {
        int wsa = WSAGetLastError();
        if (wsa == WSAEWOULDBLOCK) errno = EAGAIN;
        else if (wsa == WSAEINTR) errno = EINTR;
        else errno = EIO;
    }
    return r;
}
#define recv(s, b, l, f) win_conn_recv(s, b, l, f)
#define send(s, b, l, f) win_conn_send(s, b, l, f)
#else
#include <arpa/inet.h>
#include <sys/socket.h>
#endif

/* ---------------------------------------------------------------------------
 * Logging helper (defined here to keep the file self-contained)
 * --------------------------------------------------------------------------- */

#define LOG_ERROR(fmt, ...) fprintf(stderr, "[ERROR] conn: " fmt "\n", ##__VA_ARGS__)
#define LOG_WARN(fmt, ...)  fprintf(stderr, "[WARN]  conn: " fmt "\n", ##__VA_ARGS__)
#define LOG_INFO(fmt, ...)  fprintf(stderr, "[INFO]  conn: " fmt "\n", ##__VA_ARGS__)
#define LOG_DEBUG(fmt, ...) fprintf(stderr, "[DEBUG] conn: " fmt "\n", ##__VA_ARGS__)

/* ---------------------------------------------------------------------------
 * Buffer implementation
 * --------------------------------------------------------------------------- */

int conn_buffer_init(conn_buffer_t *buf, size_t capacity)
{
    if (!buf || capacity == 0) return -1;

    buf->data = (uint8_t *)calloc(1, capacity);
    if (!buf->data) {
        LOG_ERROR("Failed to allocate %zu byte buffer", capacity);
        return -1;
    }

    buf->capacity  = capacity;
    buf->read_pos  = 0;
    buf->write_pos = 0;
    buf->used      = 0;
    return 0;
}

void conn_buffer_free(conn_buffer_t *buf)
{
    if (buf) {
        free(buf->data);
        buf->data     = NULL;
        buf->capacity = 0;
        buf->used     = 0;
    }
}

/**
 * Write `len` bytes into the circular buffer.
 *
 * Returns 0 on success, -1 if there is not enough space.
 * We do NOT wrap around — instead we compact when needed.
 */
int conn_buffer_write(conn_buffer_t *buf, const void *data, size_t len)
{
    if (!buf || !data || len == 0) return -1;

    /* Compact if the write window is fragmented */
    if (buf->write_pos + len > buf->capacity && buf->read_pos > 0) {
        conn_buffer_compact(buf);
    }

    if (buf->used + len > buf->capacity) {
        return -1; /* Buffer full */
    }

    memcpy(buf->data + buf->write_pos, data, len);
    buf->write_pos += len;
    buf->used      += len;
    return 0;
}

/**
 * Read up to `len` bytes from the buffer into `dest`.
 *
 * Returns 0 on success, -1 if fewer than `len` bytes are available.
 */
int conn_buffer_read(conn_buffer_t *buf, void *dest, size_t len)
{
    if (!buf || !dest || len == 0) return -1;
    if (buf->used < len) return -1;

    memcpy(dest, buf->data + buf->read_pos, len);
    buf->read_pos += len;
    buf->used     -= len;

    /* Auto-reset when empty to maximize contiguous space */
    if (buf->used == 0) {
        buf->read_pos  = 0;
        buf->write_pos = 0;
    }

    return 0;
}

size_t conn_buffer_readable(const conn_buffer_t *buf)
{
    return buf ? buf->used : 0;
}

size_t conn_buffer_writable(const conn_buffer_t *buf)
{
    return buf ? (buf->capacity - buf->used) : 0;
}

/**
 * Move unread data to the front of the buffer to free contiguous write space.
 *
 * This is the "compaction" step that avoids wrap-around complexity:
 *
 *   Before: [ consumed | unread data | free space ]
 *                       ^read_pos     ^write_pos
 *
 *   After:  [ unread data | ---- all free space ---- ]
 *            ^read=0       ^write=used
 */
void conn_buffer_compact(conn_buffer_t *buf)
{
    if (!buf || buf->read_pos == 0) return;

    if (buf->used > 0) {
        memmove(buf->data, buf->data + buf->read_pos, buf->used);
    }
    buf->read_pos  = 0;
    buf->write_pos = buf->used;
}

/* ---------------------------------------------------------------------------
 * State machine validation
 *
 * Legal transitions:
 *   CONNECTING     → AUTHENTICATING | CLOSING
 *   AUTHENTICATING → READY | CLOSING
 *   READY          → SUBSCRIBED | CLOSING
 *   SUBSCRIBED     → READY | CLOSING
 *   CLOSING        → (terminal)
 * --------------------------------------------------------------------------- */

static bool is_valid_transition(conn_state_t from, conn_state_t to)
{
    /* Any state can transition to CLOSING (graceful shutdown) */
    if (to == CONN_STATE_CLOSING) return true;

    switch (from) {
        case CONN_STATE_CONNECTING:
            return to == CONN_STATE_AUTHENTICATING;
        case CONN_STATE_AUTHENTICATING:
            return to == CONN_STATE_READY;
        case CONN_STATE_READY:
            return to == CONN_STATE_SUBSCRIBED;
        case CONN_STATE_SUBSCRIBED:
            return to == CONN_STATE_READY;
        case CONN_STATE_CLOSING:
            return false;  /* Terminal state */
        default:
            return false;
    }
}

/* ---------------------------------------------------------------------------
 * Address formatting
 * --------------------------------------------------------------------------- */

static void format_address(nmq_connection_t *conn,
                           const struct sockaddr *addr,
                           socklen_t addr_len)
{
    if (addr->sa_family == AF_INET) {
        const struct sockaddr_in *in4 = (const struct sockaddr_in *)addr;
        char ip[INET_ADDRSTRLEN];
        inet_ntop(AF_INET, &in4->sin_addr, ip, sizeof(ip));
        snprintf(conn->remote_addr, CONN_MAX_ADDR_STR,
                 "%s:%u", ip, ntohs(in4->sin_port));
    } else if (addr->sa_family == AF_INET6) {
        const struct sockaddr_in6 *in6 = (const struct sockaddr_in6 *)addr;
        char ip[INET6_ADDRSTRLEN];
        inet_ntop(AF_INET6, &in6->sin6_addr, ip, sizeof(ip));
        snprintf(conn->remote_addr, CONN_MAX_ADDR_STR,
                 "[%s]:%u", ip, ntohs(in6->sin6_port));
    } else if (addr->sa_family == AF_UNIX) {
        const struct sockaddr_un *un = (const struct sockaddr_un *)addr;
        snprintf(conn->remote_addr, CONN_MAX_ADDR_STR, "unix:%s", un->sun_path);
    } else {
        snprintf(conn->remote_addr, CONN_MAX_ADDR_STR, "unknown");
    }
}

/* ---------------------------------------------------------------------------
 * Public API
 * --------------------------------------------------------------------------- */

nmq_connection_t *conn_create(int fd,
                              const struct sockaddr *addr,
                              socklen_t addr_len)
{
    nmq_connection_t *conn = (nmq_connection_t *)calloc(1, sizeof(*conn));
    if (!conn) {
        LOG_ERROR("Failed to allocate connection struct");
        return NULL;
    }

    conn->fd    = fd;
    conn->state = CONN_STATE_CONNECTING;

    /* Copy address */
    if (addr && addr_len > 0) {
        memcpy(&conn->addr, addr, addr_len);
        conn->addr_len = addr_len;
        format_address(conn, addr, addr_len);
    }

    /* Record connection time */
    clock_gettime(CLOCK_MONOTONIC, &conn->connect_time);
    conn->last_active = conn->connect_time;

    conn->heartbeat_timeout_s = CONN_HEARTBEAT_TIMEOUT_S;

    /* Allocate I/O buffers */
    if (conn_buffer_init(&conn->read_buf, CONN_BUFFER_SIZE) != 0 ||
        conn_buffer_init(&conn->write_buf, CONN_BUFFER_SIZE) != 0) {
        LOG_ERROR("Failed to allocate I/O buffers for fd=%d", fd);
        conn_buffer_free(&conn->read_buf);
        conn_buffer_free(&conn->write_buf);
        free(conn);
        return NULL;
    }

    /* Linked list pointers */
    conn->next = NULL;
    conn->prev = NULL;

    LOG_INFO("Connection created: fd=%d, remote=%s", fd, conn->remote_addr);
    return conn;
}

void conn_destroy(nmq_connection_t *conn)
{
    if (!conn) return;

    LOG_INFO("Connection destroyed: fd=%d, remote=%s, sent=%lu, recv=%lu",
             conn->fd, conn->remote_addr,
             (unsigned long)conn->bytes_sent,
             (unsigned long)conn->bytes_recv);

    /* Close the socket */
    if (conn->fd >= 0) {
        close(conn->fd);
        conn->fd = -1;
    }

    /* Free buffers */
    conn_buffer_free(&conn->read_buf);
    conn_buffer_free(&conn->write_buf);

    free(conn);
}

bool conn_set_state(nmq_connection_t *conn, conn_state_t new_state)
{
    if (!conn) return false;

    if (!is_valid_transition(conn->state, new_state)) {
        LOG_WARN("Invalid state transition: %s → %s (fd=%d)",
                 conn_state_str(conn->state),
                 conn_state_str(new_state),
                 conn->fd);
        return false;
    }

    LOG_DEBUG("State transition: %s → %s (fd=%d)",
              conn_state_str(conn->state),
              conn_state_str(new_state),
              conn->fd);

    conn->state = new_state;
    return true;
}

int conn_send(nmq_connection_t *conn, const void *data, size_t len)
{
    if (!conn || !data || len == 0) return -1;

    if (conn->state == CONN_STATE_CLOSING) {
        LOG_WARN("Attempt to send on closing connection fd=%d", conn->fd);
        return -1;
    }

    if (conn_buffer_write(&conn->write_buf, data, len) != 0) {
        LOG_WARN("Write buffer full for fd=%d (used=%zu, cap=%zu)",
                 conn->fd, conn->write_buf.used, conn->write_buf.capacity);
        return -1;
    }

    return 0;
}

ssize_t conn_recv(nmq_connection_t *conn)
{
    if (!conn || conn->fd < 0) return -1;

    /*
     * Non-blocking recv() — we read as much as the buffer can hold.
     * With edge-triggered epoll we must loop until EAGAIN, but that is
     * handled by the caller (the server event loop).
     */
    size_t space = conn_buffer_writable(&conn->read_buf);
    if (space == 0) {
        conn_buffer_compact(&conn->read_buf);
        space = conn_buffer_writable(&conn->read_buf);
        if (space == 0) {
            LOG_WARN("Read buffer full for fd=%d", conn->fd);
            errno = ENOBUFS;
            return -1;
        }
    }

    /*
     * We read directly into the write position of the circular buffer.
     * This is safe because conn_buffer_compact() ensures the write area
     * is contiguous.
     */
    ssize_t n = recv(conn->fd,
                     conn->read_buf.data + conn->read_buf.write_pos,
                     space,
                     0);

    if (n > 0) {
        conn->read_buf.write_pos += (size_t)n;
        conn->read_buf.used      += (size_t)n;
        conn->bytes_recv         += (uint64_t)n;
        conn_touch(conn);
    }

    return n;
}

ssize_t conn_flush(nmq_connection_t *conn)
{
    if (!conn || conn->fd < 0) return -1;

    size_t to_send = conn_buffer_readable(&conn->write_buf);
    if (to_send == 0) return 0;

    ssize_t n = send(conn->fd,
                     conn->write_buf.data + conn->write_buf.read_pos,
                     to_send,
                     MSG_NOSIGNAL);

    if (n > 0) {
        conn->write_buf.read_pos += (size_t)n;
        conn->write_buf.used     -= (size_t)n;
        conn->bytes_sent         += (uint64_t)n;

        /* Reset positions when buffer is drained */
        if (conn->write_buf.used == 0) {
            conn->write_buf.read_pos  = 0;
            conn->write_buf.write_pos = 0;
        }

        conn_touch(conn);
    }

    return n;
}

bool conn_is_alive(const nmq_connection_t *conn)
{
    if (!conn) return false;
    if (conn->state == CONN_STATE_CLOSING) return false;
    if (conn->fd < 0) return false;

    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);

    /*
     * Compute elapsed time since last activity.  We use CLOCK_MONOTONIC
     * to avoid issues with wall-clock adjustments (NTP, daylight saving).
     */
    double elapsed = (double)(now.tv_sec  - conn->last_active.tv_sec) +
                     (double)(now.tv_nsec - conn->last_active.tv_nsec) / 1e9;

    return elapsed < (double)conn->heartbeat_timeout_s;
}

void conn_touch(nmq_connection_t *conn)
{
    if (conn) {
        clock_gettime(CLOCK_MONOTONIC, &conn->last_active);
    }
}

void conn_get_stats(const nmq_connection_t *conn, conn_stats_t *out)
{
    if (!conn || !out) return;

    out->fd         = conn->fd;
    out->state      = conn->state;
    out->bytes_sent = conn->bytes_sent;
    out->bytes_recv = conn->bytes_recv;

    memcpy(out->client_id,   conn->client_id,   CONN_MAX_CLIENT_ID);
    memcpy(out->remote_addr, conn->remote_addr,  CONN_MAX_ADDR_STR);

    /* Calculate uptime */
    struct timespec now;
    clock_gettime(CLOCK_MONOTONIC, &now);
    out->uptime_seconds = (uint64_t)(now.tv_sec - conn->connect_time.tv_sec);
}

const char *conn_state_str(conn_state_t state)
{
    switch (state) {
        case CONN_STATE_CONNECTING:     return "CONNECTING";
        case CONN_STATE_AUTHENTICATING: return "AUTHENTICATING";
        case CONN_STATE_READY:          return "READY";
        case CONN_STATE_SUBSCRIBED:     return "SUBSCRIBED";
        case CONN_STATE_CLOSING:        return "CLOSING";
        default:                        return "UNKNOWN";
    }
}
