/**
 * @file connection.h
 * @brief Connection management for NexusMQ broker.
 *
 * Each accepted TCP or Unix-domain socket gets a `nmq_connection_t` struct
 * that tracks its lifecycle through a state machine:
 *
 *   CONNECTING ──► AUTHENTICATING ──► READY ──► SUBSCRIBED
 *                                                   │
 *                                                   ▼
 *                                                CLOSING
 *
 * The connection owns its read and write ring buffers so the event loop can
 * do scatter/gather I/O without extra copies.
 */

#pragma once

#include <stdint.h>
#include <stdbool.h>
#include <time.h>
#if defined(_WIN32) || defined(_WIN64)
#include "win_compat.h"
#include <afunix.h>
#else
#include <netinet/in.h>
#include <sys/un.h>
#endif

/* ---------------------------------------------------------------------------
 * Constants
 * --------------------------------------------------------------------------- */

/** Default heartbeat timeout in seconds. */
#define CONN_HEARTBEAT_TIMEOUT_S  30

/** Default read/write buffer size (64 KB). */
#define CONN_BUFFER_SIZE  (64 * 1024)

/** Maximum client ID length. */
#define CONN_MAX_CLIENT_ID  128

/** Maximum remote address string length. */
#define CONN_MAX_ADDR_STR   128

/* ---------------------------------------------------------------------------
 * Connection states
 * --------------------------------------------------------------------------- */

typedef enum {
    CONN_STATE_CONNECTING     = 0,  /**< TCP handshake completed, awaiting AUTH */
    CONN_STATE_AUTHENTICATING = 1,  /**< AUTH frame received, validating creds */
    CONN_STATE_READY          = 2,  /**< Authenticated, can publish */
    CONN_STATE_SUBSCRIBED     = 3,  /**< Has at least one active subscription */
    CONN_STATE_CLOSING        = 4   /**< Graceful shutdown in progress */
} conn_state_t;

/* ---------------------------------------------------------------------------
 * I/O buffer — simple circular byte buffer
 * --------------------------------------------------------------------------- */

typedef struct {
    uint8_t *data;      /**< Heap-allocated buffer */
    size_t   capacity;  /**< Total allocated bytes */
    size_t   read_pos;  /**< Next byte to read */
    size_t   write_pos; /**< Next byte to write */
    size_t   used;      /**< Bytes currently stored */
} conn_buffer_t;

/* ---------------------------------------------------------------------------
 * Connection struct
 * --------------------------------------------------------------------------- */

typedef struct nmq_connection {
    /* ── Socket ─────────────────────────────────────────────────────── */
    int              fd;           /**< Socket file descriptor */
    conn_state_t     state;        /**< Current state machine state */

    /* ── Identity ───────────────────────────────────────────────────── */
    char             client_id[CONN_MAX_CLIENT_ID];  /**< Assigned after AUTH */
    char             remote_addr[CONN_MAX_ADDR_STR]; /**< "1.2.3.4:5678" */
    union {
        struct sockaddr_in  in4;
        struct sockaddr_in6 in6;
        struct sockaddr_un  un;
    } addr;
    socklen_t        addr_len;

    /* ── Timing ─────────────────────────────────────────────────────── */
    struct timespec   connect_time;  /**< When the connection was accepted */
    struct timespec   last_active;   /**< Last successful read or write */
    int               heartbeat_timeout_s; /**< Seconds before declaring dead */

    /* ── Buffers ────────────────────────────────────────────────────── */
    conn_buffer_t     read_buf;     /**< Incoming data accumulator */
    conn_buffer_t     write_buf;    /**< Outgoing data queue */

    /* ── Statistics ──────────────────────────────────────────────────── */
    uint64_t          bytes_sent;
    uint64_t          bytes_recv;
    uint64_t          msgs_sent;
    uint64_t          msgs_recv;

    /* ── Subscription bookkeeping (opaque for topic_manager) ─────── */
    uint32_t          subscription_count;

    /* ── Auth session token (opaque for auth module) ─────────────── */
    uint64_t          session_token;

    /* ── Linked-list / pool pointers (managed by server) ────────── */
    struct nmq_connection *next;
    struct nmq_connection *prev;
} nmq_connection_t;

/* ---------------------------------------------------------------------------
 * Connection statistics snapshot
 * --------------------------------------------------------------------------- */

typedef struct {
    int           fd;
    conn_state_t  state;
    char          client_id[CONN_MAX_CLIENT_ID];
    char          remote_addr[CONN_MAX_ADDR_STR];
    uint64_t      bytes_sent;
    uint64_t      bytes_recv;
    uint64_t      uptime_seconds;
} conn_stats_t;

/* ---------------------------------------------------------------------------
 * Public API
 * --------------------------------------------------------------------------- */

/**
 * Allocate and initialize a new connection for the given socket fd.
 *
 * Sets state to CONN_STATE_CONNECTING, allocates read/write buffers,
 * records connect_time.
 *
 * @param fd          Accepted socket file descriptor (must already be non-blocking).
 * @param addr        Remote address (copied into the connection struct).
 * @param addr_len    Size of the address struct.
 * @return Heap-allocated connection, or NULL on allocation failure.
 */
nmq_connection_t *conn_create(int fd,
                              const struct sockaddr *addr,
                              socklen_t addr_len);

/**
 * Destroy a connection: close the fd, free buffers, free the struct.
 *
 * Safe to call with NULL (no-op).
 */
void conn_destroy(nmq_connection_t *conn);

/**
 * Transition the connection to a new state.
 *
 * Returns false if the transition is illegal (e.g., CLOSING → READY).
 */
bool conn_set_state(nmq_connection_t *conn, conn_state_t new_state);

/**
 * Queue data for sending on this connection.
 *
 * Copies `len` bytes from `data` into the write buffer. The event loop will
 * drain the write buffer when the socket is writable.
 *
 * @return 0 on success, -1 if the write buffer is full.
 */
int conn_send(nmq_connection_t *conn, const void *data, size_t len);

/**
 * Read available data from the socket into the read buffer.
 *
 * Uses non-blocking recv() — may return partial reads.
 *
 * @return Bytes read (>0), 0 on EOF (peer closed), -1 on error (check errno).
 */
ssize_t conn_recv(nmq_connection_t *conn);

/**
 * Flush the write buffer to the socket.
 *
 * Uses non-blocking send() — may send partial data.
 *
 * @return Bytes flushed (>=0), -1 on error.
 */
ssize_t conn_flush(nmq_connection_t *conn);

/**
 * Check whether the connection is still alive based on heartbeat timeout.
 *
 * @return true if (now - last_active) < heartbeat_timeout_s.
 */
bool conn_is_alive(const nmq_connection_t *conn);

/**
 * Touch the connection's last_active timestamp (call after successful I/O).
 */
void conn_touch(nmq_connection_t *conn);

/**
 * Populate a stats snapshot for this connection.
 */
void conn_get_stats(const nmq_connection_t *conn, conn_stats_t *out);

/**
 * Return a human-readable string for a connection state.
 */
const char *conn_state_str(conn_state_t state);

/* ---------------------------------------------------------------------------
 * Buffer helpers (also usable standalone)
 * --------------------------------------------------------------------------- */

int   conn_buffer_init(conn_buffer_t *buf, size_t capacity);
void  conn_buffer_free(conn_buffer_t *buf);
int   conn_buffer_write(conn_buffer_t *buf, const void *data, size_t len);
int   conn_buffer_read(conn_buffer_t *buf, void *dest, size_t len);
size_t conn_buffer_readable(const conn_buffer_t *buf);
size_t conn_buffer_writable(const conn_buffer_t *buf);
void  conn_buffer_compact(conn_buffer_t *buf);
